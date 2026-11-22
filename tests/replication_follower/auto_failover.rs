//! Automatic failover over real daemons (`ADR-0337` Decision 3, `ADR-0358`):
//! when the primary is lost, a voter quorum elects and promotes a follower.
//! Every wait is a bounded poll of an RPC result, never a timer.
// req: REP-005, REP-006
use super::{support::*, workload};
use riffdb_client_rust::{AttemptBudget, CallMetadata, RiffDbClient, v1};
use riffdb_storage_api::ChangelogLineageV3;
use riffdb_testkit_server::process::ChildProcessController;
use std::time::{Duration, Instant};

const LEASE_MS: u64 = 1_000;

/// The fixture's follower attaches under this hold; peers use their own.
const FOLLOWER_HOLD: [u8; 16] = [0x01; 16];

fn hex(hold: [u8; 16]) -> String {
    hold.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn fresh_request_id() -> Vec<u8> {
    riffdb_client_rust::generate_request_id()
        .unwrap()
        .into_bytes()
        .to_vec()
}

struct Cluster {
    fixture: Fixture,
    primary: ChildProcessController,
    /// Follower daemons by fixture name, in voter rank order.
    followers: Vec<(&'static str, ChildProcessController)>,
    admin: CallMetadata,
    writer: CallMetadata,
}

impl Cluster {
    /// A leased primary and one voter follower per entry of `voters`, each a
    /// registered hold reachable for epoch votes at its own endpoint.
    async fn start(voters: &[(&'static str, [u8; 16])]) -> Self {
        Self::start_with(voters, "", LEASE_MS).await
    }

    /// As `start`, with `primary_extra` added to the primary's replication
    /// section and the lease period `lease_ms`.
    async fn start_with(
        voters: &[(&'static str, [u8; 16])],
        primary_extra: &str,
        lease_ms: u64,
    ) -> Self {
        let peers = voters
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| *name != "follower")
            .collect::<Vec<_>>();
        let fixture = Fixture::with_peers(&peers);
        let mut primary = fixture.start("primary", None);
        stop(&mut primary);
        let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
        primary = fixture.start("primary", None);
        let mut control = fixture.client("primary").await;
        let replication = create_replication_capability(&mut control, &admin).await;
        workload::deploy(&mut control, &admin).await;
        let writer = workload::authority_with_seed(&mut control, &admin, 40).await;
        for (_, hold) in voters {
            register(&mut control, &admin, lineage, *hold).await;
        }
        drop(control);
        stop(&mut primary);

        let entries = voters
            .iter()
            .map(|(name, hold)| format!("\"{}@{}#127.0.0.1\"", hex(*hold), fixture.endpoint(name)))
            .collect::<Vec<_>>()
            .join(", ");
        let election_ms = lease_ms * 3;
        let section = format!(
            "\n[server.replication]\nauto_failover = true\nlease_duration_ms = {lease_ms}\nelection_timeout_ms = {election_ms}\nvoters = [{entries}]\n"
        );
        append(&fixture, "primary", &format!("{section}{primary_extra}"));
        for (name, hold) in voters {
            fixture.configure_source_with_hold(
                name,
                lineage,
                &replication,
                &fixture.endpoint("primary"),
                &hex(*hold),
            );
            append(&fixture, name, &section);
        }
        primary = fixture.start("primary", None);
        let followers = voters
            .iter()
            .map(|(name, _)| (*name, fixture.start(name, Some("follower"))))
            .collect::<Vec<_>>();
        let cluster = Self {
            fixture,
            primary,
            followers,
            admin,
            writer,
        };
        cluster.write_until_leased().await;
        cluster
    }

    /// A primary admits writes only once a voter quorum has acknowledged it,
    /// so one acknowledged write proves the lease is established.
    async fn write_until_leased(&self) {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        let mut id = 0x100_u64;
        loop {
            if self.write(id).await.is_ok() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the primary never established its voter lease"
            );
            id += 1;
        }
    }

    /// One application write to the primary under a fresh idempotency key.
    async fn write(&self, id: u64) -> Result<(), String> {
        let application = riffdb_client_rust::StableApplicationClient::connect_verified_tls(
            &self.fixture.tls_config("primary"),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        let mut client = riffdb_ticketdesk::TicketDeskClient::new(
            application,
            self.writer.clone(),
            AttemptBudget::new(1).unwrap(),
        );
        let input = riffdb_ticketdesk::CreateOrganizationInput {
            organization_id: format!("018f0000-0000-7000-8000-{id:012x}"),
            name: "lease probe".into(),
            idempotency_key: format!("auto-failover-{id}"),
        };
        client
            .create_organization(input)
            .await
            .map(|_| ())
            .map_err(|error| format!("{error:?}"))
    }

    async fn role(&self, name: &str) -> Option<i32> {
        let mut client = RiffDbClient::connect_verified_tls(&self.fixture.tls_config(name))
            .await
            .ok()?;
        client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                &self.admin,
            )
            .await
            .ok()?
            .replication
            .map(|replication| replication.role)
    }

    /// Polls every live follower until one reports the primary role, and
    /// returns its name, or `None` once `within` has elapsed.
    async fn elected(&self, live: &[&str], within: Duration) -> Option<String> {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            for name in live {
                if self.role(name).await == Some(v1::ReplicationRole::Primary as i32) {
                    return Some((*name).to_owned());
                }
            }
            tokio::task::yield_now().await;
        }
        None
    }

    fn kill(&mut self, name: &str) {
        let child = if name == "primary" {
            &mut self.primary
        } else {
            &mut self
                .followers
                .iter_mut()
                .find(|(follower, _)| *follower == name)
                .expect("a started follower")
                .1
        };
        assert!(
            !child
                .kill(Duration::from_secs(30))
                .unwrap()
                .status
                .success()
        );
    }
}

fn append(fixture: &Fixture, name: &str, section: &str) {
    let config = fixture.config(name);
    let mut document = std::fs::read_to_string(&config).unwrap();
    document.push_str(section);
    std::fs::write(config, document).unwrap();
}

async fn register(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: ChangelogLineageV3,
    hold: [u8; 16],
) {
    let registered = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: lineage.history_incarnation(),
                    leadership_epoch: lineage.leadership_epoch().get(),
                    hold_id: hold.to_vec(),
                }),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            admin,
        )
        .await
        .unwrap();
    assert!(matches!(
        registered.result,
        Some(v1::register_follower_response::Result::Receipt(_))
    ));
}

/// Bound on an election after the primary is lost: one election timeout plus
/// the rank offsets, the vote exclusion and the promotion itself, with a
/// generous margin for debug daemons. A missing election is never a slow one.
const ELECTED_WITHIN: Duration = Duration::from_secs(60);

// A sole voter whose primary dies elects itself: nothing else can answer for
// the epoch, and its own vote is a majority of one. Its retries against the
// dead primary must not keep renewing the vote exclusion of its last
// acknowledgement, or it refuses its own vote for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sole_voter_elects_itself_after_its_primary_dies() {
    let mut cluster = Cluster::start(&[("follower", FOLLOWER_HOLD)]).await;
    cluster.kill("primary");
    let elected = cluster.elected(&["follower"], ELECTED_WITHIN).await;
    assert_eq!(elected.as_deref(), Some("follower"));
}
