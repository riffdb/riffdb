//! Automatic failover over real daemons (ADR-0387 decisions 5, 6 and 9,
//! ADR-0405): three voters under a quorum policy with automatic failover,
//! the primary, node 1, and two followers, nodes 2 and 3, each recorded with
//! its registration hold. Every wait reads the daemons' own observation
//! lines or typed answers within a deadline, and every crash is a process
//! kill or an abort at an explicit promotion edge.

use super::*;
use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
use riffdb_storage_api::{
    ChangelogLineageV3, ReplicationPromotionEvidenceV1, ReplicationPromotionPhaseV1 as Phase,
};

/// The followers' registration holds, by node id.
pub(super) const HOLDS: [[u8; 16]; 2] = [[0x02; 16], [0x03; 16]];
/// The seed primary's registration hold, which a later primary registers it
/// under (ADR-0410 decision 4).
pub(super) const PRIMARY_HOLD: [u8; 16] = [0x0a; 16];
/// A registration no member's record carries.
pub(super) const NON_MEMBER_HOLD: [u8; 16] = [0x7e; 16];
/// The learner's registration hold, in the fixture with a learner.
pub(super) const LEARNER_HOLD: [u8; 16] = [0x04; 16];
/// The learner's node id, in the fixture with a learner.
pub(super) const LEARNER: u64 = 4;

/// Node `id`'s registration hold.
pub(super) fn hold(id: u64) -> [u8; 16] {
    match id {
        1 => PRIMARY_HOLD,
        LEARNER => LEARNER_HOLD,
        _ => HOLDS[usize::try_from(id - 2).unwrap()],
    }
}
/// Each node's fixture name, by node id.
const NAMES: [&str; 4] = ["primary", "follower", "peer", "learner"];
/// How long a node's log writer may trail the event it reports, on a loaded
/// host.
const RECORD_LAG_BOUND: Duration = Duration::from_secs(10);

pub(super) fn name(id: u64) -> &'static str {
    NAMES[usize::try_from(id - 1).unwrap()]
}

/// Three voters of one control group over one database and, in the fixture
/// [`Voters::prepare_with_learner`] builds, node 4 as a learner the seed
/// never promotes: three voters and a learner (ADR-0393 Amendment 1 item 10).
pub(super) struct Voters {
    pub(super) fixture: Fixture,
    pub(super) certificates: Certificates,
    ports: Vec<ExtraPort>,
    pub(super) lineage: ChangelogLineageV3,
    pub(super) admin: riffdb_client_rust::CallMetadata,
    pub(super) application: riffdb_client_rust::CallMetadata,
    database: String,
    pub(super) nodes: Vec<Option<ChildProcessController>>,
    /// Whether node 4 is a learner.
    learner: bool,
    /// The environment node 4 starts with when [`Self::form_each`] starts
    /// it.
    pub(super) learner_environment: Vec<(String, String)>,
    /// Whether the cluster's policy is quorum acknowledgement with automatic
    /// failover; otherwise local acknowledgement.
    quorum: bool,
    /// The operator registrations' generations: the followers', by node
    /// id, then the non-member's.
    pub(super) generations: [u64; 3],
    /// Optional per-node directed TCP relay mesh for symmetric and
    /// non-transitive real-daemon partition injection (ADR-0386 / WP-985).
    pub(super) relays: Option<riffdb_testkit_server::endurance::relay::PeerRelayMesh>,
}

impl Voters {
    pub(super) fn cluster(&self, id: u64) -> u16 {
        self.ports[usize::try_from(id - 1).unwrap()].port()
    }

    pub(super) fn advertised_cluster(&self, id: u64) -> u16 {
        self.relays
            .as_ref()
            .and_then(|mesh| mesh.listen_port(id))
            .unwrap_or_else(|| self.cluster(id))
    }

    pub(super) fn record(&self, id: u64) -> String {
        format!(
            "{id}@https://127.0.0.1:{}#{}",
            self.advertised_cluster(id),
            hex(&hold(id))
        )
    }

    /// As [`Self::build`], with every member's cluster listener fronted by a
    /// directed [`PeerRelayMesh`] so tests can inject symmetric and
    /// non-transitive partitions without touching product protocols.
    pub(super) async fn prepare_relayed(seed: u8, quorum: bool, learner: bool) -> Self {
        let mut voters = Self::build(seed, quorum, false, learner).await;
        let mut mesh = riffdb_testkit_server::endurance::relay::PeerRelayMesh::default();
        for id in 1..=u64::try_from(voters.ports.len()).unwrap() {
            let target = std::net::SocketAddr::from(([127, 0, 0, 1], voters.cluster(id)));
            mesh.add_node(id, std::net::SocketAddr::from(([127, 0, 0, 1], 0)), target)
                .unwrap();
        }
        voters.relays = Some(mesh);
        voters
    }

    /// Prepares the store, registrations and followers under `policy`'s
    /// configured quorum of one, with every follower bootstrapped and a write
    /// acknowledged before the control plane is configured; nothing runs.
    pub(super) async fn prepare(seed: u8) -> Self {
        Self::prepare_with(seed, true).await
    }

    /// As [`Self::prepare`], under local acknowledgement unless `quorum`.
    pub(super) async fn prepare_with(seed: u8, quorum: bool) -> Self {
        Self::prepare_holding(seed, quorum, false).await
    }

    /// As [`Self::prepare_with`]; when `hold_attachment`, node 2 bootstraps
    /// with its attaching open held (`RIFFDB_TEST_ATTACH_HOLD`, at
    /// [`Self::attach_hold`]), so it stops with its attachment still pending
    /// and the file still present.
    pub(super) async fn prepare_holding(seed: u8, quorum: bool, hold_attachment: bool) -> Self {
        Self::build(seed, quorum, hold_attachment, false).await
    }

    /// As [`Self::prepare`], with node 4 bootstrapped as a follower before
    /// the plane exists and kept a learner under it.
    pub(super) async fn prepare_with_learner(seed: u8) -> Self {
        Self::build(seed, true, false, true).await
    }

    async fn build(seed: u8, quorum: bool, hold_attachment: bool, learner: bool) -> Self {
        let peers: &[&str] = if learner {
            &["peer", "learner"]
        } else {
            &["peer"]
        };
        let fixture = Fixture::with_peers(peers);
        let attach_hold = fixture.root().join("attach-hold");
        if hold_attachment {
            std::fs::write(&attach_hold, b"").unwrap();
        }
        let attach_hold = attach_hold.to_str().unwrap().to_owned();
        let certificates = issue(&fixture);
        let ports = (0..if learner { 4 } else { 3 })
            .map(|_| fixture.reserve_port())
            .collect::<Vec<_>>();
        let deadline = Instant::now() + GROUP_TIMEOUT;
        let mut primary = fixture.start("primary", None);
        stop(&mut primary);
        let (lineage, admin, token) = seed_primary(&fixture.database("primary"));
        fixture.write_protected("admin.token", token.as_bytes());
        primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        let replication = create_replication_capability(&mut client, &admin).await;
        fixture.write_protected("replication.token", replication.as_bytes());
        workload::deploy(&mut client, &admin).await;
        let mut generations = [0; 3];
        for (generation, hold) in generations
            .iter_mut()
            .zip(HOLDS.into_iter().chain([NON_MEMBER_HOLD]))
        {
            *generation = register_hold(&mut client, &admin, lineage, hold, 4096).await;
        }
        if learner {
            register_hold(&mut client, &admin, lineage, LEARNER_HOLD, 4096).await;
        }
        let application = riffdb_client_rust::CallMetadata::authenticated(
            riffdb_client_rust::BearerCredential::new(
                &workload::authority_token_with_seed(&mut client, &admin, seed).await,
            )
            .unwrap(),
        );
        let followers = if learner {
            vec![2, 3, LEARNER]
        } else {
            vec![2, 3]
        };
        for &id in &followers {
            fixture.configure_source_with_hold(
                name(id),
                lineage,
                &replication,
                &fixture.endpoint("primary"),
                &hex(&hold(id)),
            );
        }
        drop(client);
        stop(&mut primary);
        if quorum {
            append_replication(
                &fixture,
                "primary",
                "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
            );
        }
        // Both followers bootstrap and acknowledge before the plane exists.
        let mut primary = fixture.start("primary", None);
        let mut follower = if hold_attachment {
            fixture.start_with_env(
                "follower",
                Some("follower"),
                &[("RIFFDB_TEST_ATTACH_HOLD", attach_hold.as_str())],
            )
        } else {
            fixture.start("follower", Some("follower"))
        };
        let mut peer = fixture.start("peer", Some("follower"));
        let mut learner_node = learner.then(|| fixture.start("learner", Some("follower")));
        await_quorum_acknowledged_probe(&fixture, &application, 0x70, deadline).await;
        if let Some(learner_node) = learner_node.as_mut() {
            stop(learner_node);
        }
        stop(&mut peer);
        stop(&mut follower);
        stop(&mut primary);
        // Under the plane each member streams from the designee its plane
        // applies, on that member's cluster listener under its own member
        // leaf (CPC-024), never from a configured source (ADR-0414
        // Amendment 1 decision 4).
        for &id in &followers {
            fixture.remove_source(name(id));
        }
        let database = hex(lineage.database_id().as_bytes());
        let nodes = (0..ports.len()).map(|_| None).collect();
        Self {
            fixture,
            certificates,
            ports,
            lineage,
            admin,
            application,
            database,
            nodes,
            learner,
            learner_environment: Vec::new(),
            quorum,
            generations,
            relays: None,
        }
    }

    /// The process of node `id` under the control plane, with `environment`.
    fn spec(&self, id: u64, environment: &[(&str, &str)]) -> ChildProcessSpec {
        let ids = 1..=u64::try_from(self.ports.len()).unwrap();
        let members = ids
            .clone()
            .map(|id| self.record(id))
            .collect::<Vec<_>>()
            .join(",");
        let added = format!(
            "{};voter:{},{}",
            hex(&CLUSTER),
            self.record(1),
            ids.skip(1)
                .map(|id| format!("learner:{}", self.record(id)))
                .collect::<Vec<_>>()
                .join(",")
        );
        let leaf = &self.certificates.nodes[usize::try_from(id - 1).unwrap()];
        let mut spec = if id == 1 {
            let mut seed = spec(
                &self.fixture,
                &self.certificates,
                leaf,
                name(id),
                id,
                self.cluster(id),
                None,
                Some((self.database.as_str(), members.as_str())),
                None,
            )
            .env(
                "RIFFDB_TEST_CONTROL_POLICY",
                if self.quorum {
                    "quorum:1:auto"
                } else {
                    "local"
                },
            )
            .unwrap()
            .env("RIFFDB_TEST_CONTROL_HOLD", hex(&PRIMARY_HOLD))
            .unwrap();
            if self.learner {
                seed = seed
                    .env("RIFFDB_TEST_CONTROL_LEARNERS", LEARNER.to_string())
                    .unwrap();
            }
            seed
        } else {
            // A test may hand a joiner a join file of its own.
            let own = environment
                .iter()
                .any(|(key, _)| *key == "RIFFDB_TEST_CONTROL_INITIAL");
            spec(
                &self.fixture,
                &self.certificates,
                leaf,
                name(id),
                id,
                self.cluster(id),
                Some("follower"),
                None,
                (!own).then_some(added.as_str()),
            )
            .env("RIFFDB_TEST_CONTROL_HOLD", hex(&hold(id)))
            .unwrap()
        };
        if self.relays.is_some() {
            spec = spec
                .env(
                    "RIFFDB_TEST_CONTROL_ADVERTISE",
                    format!("https://127.0.0.1:{}", self.advertised_cluster(id)),
                )
                .unwrap();
        }
        for (key, value) in environment {
            spec = spec.env(key, value).unwrap();
        }
        spec
    }

    /// Spawns node `id` under the control plane and returns the child
    /// controller directly (for startup refusal tests).
    pub(super) fn spawn(&self, id: u64, environment: &[(&str, &str)]) -> ChildProcessController {
        ChildProcessController::spawn(&self.spec(id, environment)).unwrap()
    }

    /// Starts node `id` under the control plane.
    pub(super) fn start(&mut self, id: u64, environment: &[(&str, &str)]) {
        let process = ChildProcessController::spawn(&self.spec(id, environment)).unwrap();
        if let Some(relays) = &self.relays {
            relays.register_pid(id, process.pid());
        }
        self.nodes[usize::try_from(id - 1).unwrap()] = Some(process);
    }

    /// Starts node `id` under the control plane, writing JSON operational
    /// logs under `<name>-logs` ([`Self::records`]).
    pub(super) fn start_logged(&mut self, id: u64, environment: &[(&str, &str)]) {
        let spec = self
            .spec(id, environment)
            .arg("--log-format")
            .unwrap()
            .arg("json")
            .unwrap()
            .arg("--log-directory")
            .unwrap()
            .arg(self.fixture.root().join(format!("{}-logs", name(id))))
            .unwrap();
        let process = ChildProcessController::spawn(&spec).unwrap();
        if let Some(relays) = &self.relays {
            relays.register_pid(id, process.pid());
        }
        self.nodes[usize::try_from(id - 1).unwrap()] = Some(process);
    }

    /// Node `id`'s operational records with `code`, as written by
    /// [`Self::start_logged`], in order.
    pub(super) fn records(&self, id: u64, code: &str) -> Vec<serde_json::Value> {
        std::fs::read_to_string(
            self.fixture
                .root()
                .join(format!("{}-logs/riffdb.log", name(id))),
        )
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["event_code"] == code)
        .collect()
    }

    /// Node `id`'s `code` records once at least one is written. A record is
    /// emitted before the event a test observes on the node's stdout, but the
    /// log file's writer thread lands it asynchronously, so a single read
    /// right after that event can miss it. Fails if none is written within
    /// [`RECORD_LAG_BOUND`] or by `deadline`.
    pub(super) fn await_records(
        &self,
        id: u64,
        code: &str,
        deadline: Instant,
    ) -> Vec<serde_json::Value> {
        let started = Instant::now();
        let bound = (started + RECORD_LAG_BOUND).min(deadline);
        loop {
            let records = self.records(id, code);
            if !records.is_empty() {
                return records;
            }
            assert!(
                Instant::now() < bound,
                "node {id} wrote no {code} record within {:?}",
                started.elapsed()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The file that holds a pending attachment's open while it exists.
    pub(super) fn attach_hold(&self) -> std::path::PathBuf {
        self.fixture.root().join("attach-hold")
    }

    pub(super) fn node(&self, id: u64) -> &ChildProcessController {
        self.nodes[usize::try_from(id - 1).unwrap()]
            .as_ref()
            .expect("a running node")
    }

    /// Starts the group, the followers with `environment`, and returns once
    /// the seed formed three voters, was designated, and released a write
    /// acknowledged by a follower.
    pub(super) async fn form(&mut self, environment: &[(&str, &str)], deadline: Instant) {
        self.form_with(&[], environment, deadline).await;
    }

    /// As [`Self::form`], starting the seed with `seed`.
    pub(super) async fn form_with(
        &mut self,
        seed: &[(&str, &str)],
        environment: &[(&str, &str)],
        deadline: Instant,
    ) {
        self.form_each(seed, [environment, environment], deadline)
            .await;
    }

    /// As [`Self::form_with`], starting nodes 2 and 3 with their own
    /// environments, in that order.
    pub(super) async fn form_each(
        &mut self,
        seed: &[(&str, &str)],
        followers: [&[(&str, &str)]; 2],
        deadline: Instant,
    ) {
        self.form_each_with(seed, followers, false, deadline).await;
    }

    /// As [`Self::form_each`], with every node writing JSON operational logs
    /// ([`Self::records`]).
    pub(super) async fn form_each_logged(
        &mut self,
        seed: &[(&str, &str)],
        followers: [&[(&str, &str)]; 2],
        deadline: Instant,
    ) {
        self.form_each_with(seed, followers, true, deadline).await;
    }

    async fn form_each_with(
        &mut self,
        seed: &[(&str, &str)],
        followers: [&[(&str, &str)]; 2],
        logged: bool,
        deadline: Instant,
    ) {
        let start = |voters: &mut Self, id: u64, environment: &[(&str, &str)]| {
            if logged {
                voters.start_logged(id, environment);
            } else {
                voters.start(id, environment);
            }
        };
        start(self, 1, seed);
        expect_line(self.node(1), "riffdbd-ready-v1\t", deadline);
        start(self, 2, followers[0]);
        start(self, 3, followers[1]);
        let joiners = if self.learner {
            let environment = self.learner_environment.clone();
            let environment = environment
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect::<Vec<_>>();
            self.start(LEARNER, &environment);
            vec![2, 3, LEARNER]
        } else {
            vec![2, 3]
        };
        // Each joiner's plane starts before the seed can promote it.
        for &id in &joiners {
            expect_line(
                self.node(id),
                &format!("{OBSERVED}\tstarted\t{id}"),
                deadline,
            );
        }
        expect_formed_and_designated(self.node(1), 3, deadline);
        for &id in &joiners {
            expect_line(
                self.node(id),
                &format!("{OBSERVED}\tmember\t{id}"),
                deadline,
            );
        }
        await_quorum_acknowledged_probe(&self.fixture, &self.application, 0x71, deadline).await;
    }

    /// Kills node `id` without a clean shutdown.
    pub(super) fn kill(&mut self, id: u64) {
        let mut process = self.nodes[usize::try_from(id - 1).unwrap()]
            .take()
            .expect("a running node");
        process.kill(GROUP_TIMEOUT).unwrap();
    }

    /// Stops node `id` cleanly.
    pub(super) fn stop(&mut self, id: u64) {
        let mut process = self.nodes[usize::try_from(id - 1).unwrap()]
            .take()
            .expect("a running node");
        stop(&mut process);
    }
}

/// What one survivor printed or did within a slice.
pub(super) enum Seen {
    Line(String),
    Quiet,
    Exited,
}

pub(super) fn seen(process: &ChildProcessController, slice: Duration) -> Seen {
    match process.wait_for_readiness("riffdb", slice) {
        Ok(line) => Seen::Line(line),
        Err(ChildProcessError::UnexpectedReadiness | ChildProcessError::ReadinessTimeout) => {
            Seen::Quiet
        }
        Err(ChildProcessError::ReadinessDisconnected) => Seen::Exited,
        Err(error) => panic!("reading a survivor: {error:?}"),
    }
}

/// Reads both survivors until one reports its own designation complete
/// (`Designated`), or, when `abort` names a promotion edge, until one exits
/// after reporting that it aborted at exactly that edge; returns that
/// node's id and whether it exited. Any other exit fails the test.
pub(super) fn await_designee(
    voters: &Voters,
    abort: Option<&str>,
    deadline: Instant,
) -> (u64, bool) {
    let mut aborted = [false; 2];
    loop {
        assert!(Instant::now() < deadline, "no survivor was designated");
        for id in [2, 3] {
            let Some(process) = voters.nodes[usize::try_from(id - 1).unwrap()].as_ref() else {
                continue;
            };
            match seen(process, Duration::from_millis(100)) {
                Seen::Line(line) if line.starts_with("riffdbd-test-abort-v1\t") => {
                    assert_eq!(
                        Some(&line["riffdbd-test-abort-v1\t".len()..]),
                        abort,
                        "node {id} aborted at another edge"
                    );
                    aborted[usize::try_from(id - 2).unwrap()] = true;
                }
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1")
                            && !line.ends_with("\tfailed")
                            && !line.ends_with("\tform-failed"),
                        "node {id}: {line}"
                    );
                    if line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                        && line.ends_with("\tDesignated")
                    {
                        return (id, false);
                    }
                }
                Seen::Exited if aborted[usize::try_from(id - 2).unwrap()] => return (id, true),
                Seen::Exited => panic!("node {id} exited without aborting at {abort:?}"),
                Seen::Quiet => {}
            }
        }
    }
}

/// Waits until one of the running nodes `ids` reports its designation;
/// a failure or exit of any of them fails the test.
pub(super) fn await_designee_among(voters: &Voters, ids: &[u64], deadline: Instant) -> u64 {
    loop {
        assert!(Instant::now() < deadline, "none of {ids:?} was designated");
        for &id in ids {
            let Some(process) = voters.nodes[usize::try_from(id - 1).unwrap()].as_ref() else {
                continue;
            };
            match seen(process, Duration::from_millis(100)) {
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1")
                            && !line.ends_with("\tfailed")
                            && !line.ends_with("\tform-failed"),
                        "node {id}: {line}"
                    );
                    if line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                        && line.ends_with("\tDesignated")
                    {
                        return id;
                    }
                }
                Seen::Exited => panic!("node {id} exited"),
                Seen::Quiet => {}
            }
        }
    }
}

/// One write of `probe` released by node `id` (retried while its outcome
/// is unknown or the node unavailable): its result.
pub(super) async fn released_on(
    voters: &Voters,
    id: u64,
    probe: u8,
    deadline: Instant,
) -> riffdb_client_rust::TypedCommandResult<riffdb_ticketdesk::CreateOrganizationOutcome> {
    use riffdb_ticketdesk::*;
    // One release waits at most two group budgets, so a node that never
    // releases fails here with its last answer, not at the test's deadline.
    let deadline = deadline.min(Instant::now() + 2 * GROUP_TIMEOUT);
    let mut client = TicketDeskClient::new(
        within(
            deadline,
            || format!("connecting to node {id} for probe {probe:02x}"),
            voters.fixture.application_client_for(name(id)),
        )
        .await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(2).unwrap(),
    );
    let mut last = None;
    let mut attempts = 0_u32;
    loop {
        attempts += 1;
        let attempt = within(
            deadline,
            || format!("node {id}, probe {probe:02x}, attempt {attempts}, after {last:?}"),
            client.create_organization(CreateOrganizationInput {
                name: "failover probe".into(),
                organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
                idempotency_key: format!("acknowledgement-probe-{probe:02x}"),
            }),
        )
        .await;
        match attempt {
            Ok(result) => return result,
            Err(error) => {
                assert!(
                    matches!(
                        &error,
                        riffdb_client_rust::ApplicationClientError::Client(
                            riffdb_client_rust::ClientError::OutcomeUnknown(_)
                        )
                    ) || matches!(
                        &error,
                        riffdb_client_rust::ApplicationClientError::Client(client)
                            if matches!(
                                client.public_error().map(|public| public.kind()),
                                Some(
                                    riffdb_errors::PublicErrorKind::OutcomeUnknown
                                        | riffdb_errors::PublicErrorKind::StorageUnavailable
                                )
                            ) || matches!(
                                client.application_error().map(|error| error.code()),
                                Some(
                                    riffdb_errors::ApplicationErrorCode::OutcomeUnknown
                                        | riffdb_errors::ApplicationErrorCode::StorageUnavailable
                                )
                            )
                    ),
                    "unexpected probe failure on node {id}: {error:?}"
                );
                last = Some(error);
            }
        }
        assert!(
            Instant::now() < deadline,
            "node {id} never released probe {probe:02x} after {attempts} attempts; last answer {last:?}"
        );
    }
}

/// One write of `probe` on node `id`, admitted but never released: the
/// designation's policy counts K follower acknowledgements at its epoch
/// (ADR-0387 annex 4.8, ADR-0408 decision 4), and a survivor held before it
/// crosses the designee's anchor acknowledges nothing under the new epoch
/// (ADR-0410 Amendment 2), so the answer is `OutcomeUnknown`. Retried while
/// the node is unavailable; a release fails the test.
pub(super) async fn unreleased_on(voters: &Voters, id: u64, probe: u8, deadline: Instant) {
    use riffdb_ticketdesk::*;
    let deadline = deadline.min(Instant::now() + 2 * GROUP_TIMEOUT);
    let mut client = TicketDeskClient::new(
        within(
            deadline,
            || format!("connecting to node {id} for probe {probe:02x}"),
            voters.fixture.application_client_for(name(id)),
        )
        .await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let mut attempts = 0_u32;
    loop {
        attempts += 1;
        let attempt = within(
            deadline,
            || format!("node {id}, unreleased probe {probe:02x}, attempt {attempts}"),
            client.create_organization(CreateOrganizationInput {
                name: "failover probe".into(),
                organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
                idempotency_key: format!("acknowledgement-probe-{probe:02x}"),
            }),
        )
        .await;
        let error = match attempt {
            Ok(result) => panic!(
                "node {id} released probe {probe:02x} without its policy's acknowledgements: {result:?}"
            ),
            Err(error) => error,
        };
        let unknown = matches!(
            &error,
            riffdb_client_rust::ApplicationClientError::Client(
                riffdb_client_rust::ClientError::OutcomeUnknown(_)
            )
        ) || matches!(
            &error,
            riffdb_client_rust::ApplicationClientError::Client(client)
                if client.public_error().map(|public| public.kind())
                    == Some(riffdb_errors::PublicErrorKind::OutcomeUnknown)
                    || client.application_error().map(|error| error.code())
                        == Some(riffdb_errors::ApplicationErrorCode::OutcomeUnknown)
        );
        if unknown {
            return;
        }
        assert!(
            matches!(
                &error,
                riffdb_client_rust::ApplicationClientError::Client(client)
                    if client.public_error().map(|public| public.kind())
                        == Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
                        || client.application_error().map(|error| error.code())
                            == Some(riffdb_errors::ApplicationErrorCode::StorageUnavailable)
            ),
            "unexpected probe failure on node {id}: {error:?}"
        );
        assert!(
            Instant::now() < deadline,
            "node {id} never admitted probe {probe:02x} after {attempts} attempts; last answer {error:?}"
        );
    }
}

/// Waits until running member `id`, started with
/// `RIFFDB_TEST_OBSERVE_APPLIED`, reports a durable applied application
/// commit head at or above `sequence`.
pub(super) fn await_member_holds(voters: &Voters, id: u64, sequence: u64, deadline: Instant) {
    loop {
        let line = expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tmember-applied\t"),
            deadline,
        );
        let head = line
            .rsplit('\t')
            .next()
            .and_then(|head| head.parse::<u64>().ok())
            .expect("an applied head");
        if head >= sequence {
            return;
        }
    }
}

/// The published lineage of primary node `id`'s store, read while it is
/// stopped.
pub(super) fn primary_lineage(voters: &Voters, id: u64) -> ChangelogLineageV3 {
    open_primary(&voters.fixture.database(name(id)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage()
}

/// The application commit head of node `id`'s store, read while it is
/// stopped.
pub(super) fn application_head(voters: &Voters, id: u64) -> Option<u64> {
    open_primary(&voters.fixture.database(name(id)))
        .shared_ports()
        .read_application_frontier()
        .unwrap()
        .map(|head| head.get())
}

/// The designee's store after it stopped: exactly one Promotion
/// transaction, a valid store at `epoch` with a new incarnation, and a
/// record whose evidence holds both survivors' reports and RPO 0.
pub(super) fn assert_promoted_once(voters: &Voters, designee: u64) -> ChangelogLineageV3 {
    let fixture = &voters.fixture;
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        fixture.database(name(designee)),
        fixture.root().join(format!("{}-backups", name(designee))),
    )
    .unwrap();
    let receipts = owner.promotion_receipts().unwrap();
    let committed = receipts
        .receipts()
        .iter()
        .filter(|receipt| {
            matches!(
                receipt.phase(),
                Phase::CutoverCommitted | Phase::Validated | Phase::Succeeded
            )
        })
        .count();
    assert_eq!(committed, 1, "exactly one Promotion transaction");
    assert!(
        receipts
            .receipts()
            .iter()
            .all(|receipt| receipt.is_terminal())
    );
    let record = super::support::current_promotion(&owner).expect("the promotion record");
    let selection = record.attempt().selection().expect("a selection");
    let ReplicationPromotionEvidenceV1::Designation(evidence) = selection.evidence() else {
        panic!("a designation promotion")
    };
    let reporters = evidence
        .reports()
        .keys()
        .map(|id| id.get())
        .collect::<Vec<_>>();
    assert_eq!(reporters, vec![2, 3], "both survivors' reports");
    assert_eq!(evidence.designee().get(), designee);
    assert_eq!(selection.application_rpo(), 0, "RPO 0");
    let published = selection.published_lineage();
    assert_eq!(published.leadership_epoch(), evidence.epoch());
    drop(owner);
    let lineage = open_primary(&fixture.database(name(designee)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    // A later term may have continued the designee by an epoch step.
    assert_eq!(lineage.database_id(), published.database_id());
    assert_eq!(
        lineage.history_incarnation(),
        published.history_incarnation()
    );
    assert!(lineage.leadership_epoch() >= published.leadership_epoch());
    assert_eq!(
        lineage.history_incarnation(),
        voters.lineage.history_incarnation() + 1,
        "a new incarnation"
    );
    lineage
}

/// The registrations of node `id`'s store, read while it is stopped, whose
/// holds are at `lineage`'s history incarnation, in audit order, and its
/// application commit head.
pub(super) fn registrations_at_incarnation(
    voters: &Voters,
    id: u64,
    lineage: ChangelogLineageV3,
) -> (
    Vec<riffdb_storage_api::StoredReplicationAdministrationV1>,
    Option<u64>,
) {
    use riffdb_storage_api::{
        AdministrationAuditReader as _, AdministrationAuditScan, AdministrationAuditScanRequest,
        ReplicationAdministrationActionV1, StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    let ports = open_primary(&voters.fixture.database(name(id)));
    let incarnation = lineage.history_incarnation();
    // A reopened promoted store builds its command locator in the
    // background; its audit is unavailable until that completes.
    let started = Instant::now();
    let mut backoff = PollBackoff::new();
    let scan = loop {
        match ports.scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(500).unwrap(),
        )) {
            Err(error)
                if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                    && started.elapsed() < GROUP_TIMEOUT =>
            {
                backoff.pause();
            }
            scan => break scan.unwrap(),
        }
    };
    let AdministrationAuditScan::ExactEnd { records } = scan else {
        panic!("bounded administration evidence must end");
    };
    let registrations = records
        .into_iter()
        .filter_map(|record| match record.into_parts().0 {
            StoredAdministrationAuditRecordV1::Replication(value)
                if value.action() == ReplicationAdministrationActionV1::RegisterFollower
                    && value.after().hold().lineage().history_incarnation() == incarnation =>
            {
                Some(*value)
            }
            _ => None,
        })
        .collect();
    let head = ports
        .shared_ports()
        .read_application_frontier()
        .unwrap()
        .map(|head| head.get());
    (registrations, head)
}

/// ADR-0410 decision 4 and Amendment 1 (CPC-012): the designee's store
/// holds exactly one registration of every other member's and learner's
/// hold at its own lineage, attached with the hold at its anchor, each
/// audited under the `riffdb-control-plane` service principal at the
/// designation's epoch, and every one written before the first
/// application write of its incarnation. Returns them.
pub(super) fn assert_registered_at_anchor(
    voters: &Voters,
    designee: u64,
    lineage: ChangelogLineageV3,
) -> Vec<riffdb_storage_api::StoredReplicationAdministrationV1> {
    use riffdb_storage_api::{FollowerRegistrationPhaseV1, ReplicationAdministrationOriginV1};
    let (registrations, head) = registrations_at_incarnation(voters, designee, lineage);
    let mut registered = registrations
        .iter()
        .map(|record| *record.after().hold().id().as_bytes())
        .collect::<Vec<_>>();
    registered.sort_unstable();
    let members: &[u64] = if voters.learner {
        &[1, 2, 3, LEARNER]
    } else {
        &[1, 2, 3]
    };
    let mut expected = members
        .iter()
        .copied()
        .filter(|id| *id != designee)
        .map(hold)
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(
        registered, expected,
        "exactly one registration of every other member's hold"
    );
    let anchor = registrations[0].after().hold().fence();
    for record in &registrations {
        let after = record.after();
        assert_eq!(
            after.hold().lineage().history_incarnation(),
            lineage.history_incarnation()
        );
        assert_eq!(after.hold().fence(), anchor, "every hold at the anchor");
        assert_eq!(after.phase(), FollowerRegistrationPhaseV1::Attached);
        // Nothing of the application was written between the anchor and
        // the registration: it precedes the incarnation's first write.
        assert_eq!(
            record.observed().frontier().application(),
            anchor.frontier().application(),
            "registered before any application write"
        );
        let ReplicationAdministrationOriginV1::ControlPlane {
            principal,
            designation_epoch,
        } = record.origin()
        else {
            panic!("a control-plane registration, not an operator's")
        };
        assert_eq!(principal.principal_id().as_str(), "riffdb-control-plane");
        assert_eq!(principal.actor_kind(), riffdb_types::ActorKind::Service);
        assert_eq!(
            *designation_epoch,
            after.hold().lineage().leadership_epoch()
        );
        assert!(*designation_epoch > voters.lineage.leadership_epoch());
    }
    assert!(
        head > anchor.frontier().application().map(|head| head.get()),
        "the designee admitted a write after registering"
    );
    registrations
}

/// ADR-0405's check: the primary is killed after a quorum-acknowledged
/// write; the survivors designate by `Fork`, and the designee promotes and
/// admits a write at the designated epoch with a new incarnation that reads
/// the earlier one; its receipt holds both reports and RPO 0; an operator
/// `PromoteFollower` on the other survivor is refused before drain with the
/// control-plane remedy and leaves that follower intact. The other survivor,
/// at the anchor's predecessor tail, crosses the `Fork` anchor in place with
/// no bootstrap and re-attaches (ADR-0410 decision 2, CPC-011). ADR-0410
/// Amendment 2: while it is held before crossing, the retried write at the
/// anchor is not released, since a member registered at the anchor has
/// acknowledged nothing under the new epoch; once it crosses and
/// acknowledges, the retry is released, as is a new write, and no
/// quorum-acknowledged commit is lost from the re-attached node (CPC-007).
// req: CPC-028, REP-005, CPC-007, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_designee_promotes_after_its_primary_dies() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(44).await;
    let held = voters.fixture.root().join("crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    let environment = [("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())];
    voters.form(&environment, deadline).await;
    // The quorum-acknowledged write the designee must hold; wait for both
    // survivors to hold the primary's tail before killing node 1 so the other
    // survivor deterministically starts at the anchor's predecessor tail and
    // crosses the `Fork` anchor in place.
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);
    let written = acknowledged.commit_sequence.expect("a committed write");
    super::deposed::applied_by_both(&voters, written, deadline).await;
    super::fences::followers_hold_primary_tail(&voters, deadline).await;
    voters.kill(1);

    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    // The earlier write's retry and a new write are admitted at the
    // designated epoch but not released: the designation's quorum:1 policy
    // needs a follower acknowledgement under the new epoch, and a member
    // registered at the anchor has acknowledged nothing (ADR-0410
    // Amendment 2) while it is held before crossing.
    unreleased_on(&voters, designee, 0x72, deadline).await;
    unreleased_on(&voters, designee, 0x73, deadline).await;

    // An operator promotion on the other survivor is refused before drain.
    let mut client = voters.fixture.client(name(other)).await;
    let hold = HOLDS[usize::try_from(other - 2).unwrap()];
    let refused = client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: fresh_request_id(),
                operation_id: fresh_request_id(),
                fence_operation_id: fresh_request_id(),
                target: Some(follower_target(voters.lineage, hold)),
                registration_generation: 1,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &voters.admin,
        )
        .await
        .expect_err("a control plane owns promotion");
    let riffdb_client_rust::ClientError::Public(refused) = refused else {
        panic!("a public refusal: {refused:?}")
    };
    assert_eq!(
        refused.kind(),
        riffdb_errors::PublicErrorKind::AuthorizationDenied
    );
    assert_eq!(
        refused.operator_remedy(),
        Some(riffdb_errors::OperatorRemedyCode::UseControlPlanePromotion)
    );
    drop(client);

    // Released, the other survivor crosses the anchor in place and
    // acknowledges under the new epoch: the retry is released as the
    // original commit, and a new write is released.
    std::fs::remove_file(&held).unwrap();
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    let retried = released_on(&voters, designee, 0x72, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(other);
    voters.stop(designee);

    // The other survivor promoted nothing: any attempt it audited was
    // closed before drain, with no selection, and no promotion record
    // exists.
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        voters.fixture.database(name(other)),
        voters
            .fixture
            .root()
            .join(format!("{}-backups", name(other))),
    )
    .unwrap();
    for receipt in owner.promotion_receipts().unwrap().receipts() {
        assert!(receipt.is_terminal(), "{:?}", receipt.phase());
        assert!(receipt.selection().is_none(), "never selected");
        assert!(
            !matches!(
                receipt.phase(),
                Phase::Draining | Phase::Offline | Phase::CutoverPending
            ),
            "never drained: {:?}",
            receipt.phase()
        );
    }
    assert!(super::support::current_promotion(&owner).is_none());
    drop(owner);

    let lineage = assert_promoted_once(&voters, designee);
    // The unreleased write committed durably at the designated epoch, above
    // the acknowledged one the designee holds (RPO 0).
    assert!(lineage.leadership_epoch() > voters.lineage.leadership_epoch());
    assert!(application_head(&voters, designee) > acknowledged.commit_sequence);
    // It opens, fully validated, as an attached follower of the designee's
    // incarnation, holding every released commit (CPC-007).
    let history = super::oracle::follower(&voters.fixture.database(name(other)))
        .journal_tail_history()
        .unwrap();
    let follower = history.lineage();
    assert_eq!(follower.database_id(), voters.lineage.database_id());
    assert_eq!(
        follower.history_incarnation(),
        lineage.history_incarnation(),
        "the follower crossed into the designee's incarnation"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the re-attached follower holds every released commit"
    );
}

/// WP-1034 / ADR-0387: when a survivor is behind the designee's `Fork` anchor
/// (it never applied the quorum-acknowledged write before the primary died),
/// its open is refused `BehindForkAnchor` and enters the rebuild transition.
/// While held before rebuild (and before the generation stops), its read
/// publication stays intact and a manual `PromoteFollower` still returns the
/// typed `AuthorizationDenied(UseControlPlanePromotion)` refusal rather than
/// `DetailsFree(EmergencyInternal)`.
// req: CPC-028, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manual_promotion_on_a_follower_behind_a_fork_anchor_is_refused_as_control_plane_owned() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(45).await;
    let held = voters.fixture.root().join("behind-crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    let stream = voters.fixture.root().join("behind-stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    voters
        .form_each(
            &[],
            [
                &[("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())],
                &[
                    ("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str()),
                    ("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str()),
                ],
            ],
            deadline,
        )
        .await;

    // Hold node 3's stream so only node 2 acknowledges `0x72` before node 1
    // dies. Node 2 is therefore designated at `0x72`, leaving node 3 behind
    // the Fork anchor when it connects to node 2.
    std::fs::write(&stream, b"").unwrap();
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);
    let written = acknowledged.commit_sequence.expect("a committed write");
    super::fences::line_of(voters.node(3), "stream-held\t", deadline);
    assert!(
        super::fences::applied_on(&voters, 3).await < Some(written),
        "node 3 stayed behind the anchor commit"
    );
    voters.kill(1);

    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(designee, 2, "node 2 holds the quorum-acknowledged write");
    // Release node 3's held frame only after node 2 is designated at a higher
    // epoch: node 3 refuses the stale frame, reconnects to node 2 behind its
    // `Fork` anchor, and pauses at `crossing-held`.
    std::fs::remove_file(&stream).unwrap();
    expect_line(
        voters.node(3),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );

    // An operator promotion on node 3 while held at `BehindForkAnchor` must
    // still answer the typed control-plane-owned refusal, never EmergencyInternal.
    let mut client = voters.fixture.client(name(3)).await;
    let refused = client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: fresh_request_id(),
                operation_id: fresh_request_id(),
                fence_operation_id: fresh_request_id(),
                target: Some(follower_target(voters.lineage, HOLDS[1])),
                registration_generation: 1,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &voters.admin,
        )
        .await
        .expect_err("a control plane owns promotion");
    let riffdb_client_rust::ClientError::Public(refused) = refused else {
        panic!("expected a typed public refusal, got: {refused:?}")
    };
    assert_eq!(
        refused.kind(),
        riffdb_errors::PublicErrorKind::AuthorizationDenied
    );
    assert_eq!(
        refused.operator_remedy(),
        Some(riffdb_errors::OperatorRemedyCode::UseControlPlanePromotion)
    );
    drop(client);

    // Releasing the hold lets node 3 rebuild and re-attach in node 2's
    // incarnation with every released commit.
    std::fs::remove_file(&held).unwrap();
    let retried = released_on(&voters, 2, 0x72, deadline).await;
    assert!(retried.replayed);
    let fresh = released_on(&voters, 2, 0x74, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(3);
    voters.stop(2);

    let lineage = assert_promoted_once(&voters, 2);
    let history = super::oracle::follower(&voters.fixture.database(name(3)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation()
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence
    );
}

/// ADR-0405 decision 6: a designee killed at `edge` of its promotion
/// restarts, and the cluster completes the failover with exactly one
/// Promotion transaction and a valid store.
async fn a_designee_killed_at(edge: &str) {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(45).await;
    voters
        .form(&[("RIFFDB_PROMOTION_ABORT", edge)], deadline)
        .await;
    let acknowledged = released_on(&voters, 1, 0x74, deadline).await;
    voters.kill(1);
    let (designee, exited) = await_designee(&voters, Some(edge), deadline);
    assert!(exited, "the designee aborted at {edge}");
    let exit = voters.nodes[usize::try_from(designee - 1).unwrap()]
        .take()
        .unwrap()
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    {
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(exit.status.signal(), Some(6), "the exit is the abort");
    }
    voters.start(designee, &[]);
    let (completed, _) = await_designee(&voters, None, deadline);
    assert_eq!(completed, designee, "the same survivor completes");
    // The retry is released as the original commit once the other
    // survivor crosses the anchor and acknowledges it under the new epoch
    // (ADR-0410 decision 2 and Amendment 2).
    let retried = released_on(&voters, designee, 0x74, deadline).await;
    assert!(retried.replayed);
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);
    voters.stop(5 - designee);
    voters.stop(designee);
    assert_promoted_once(&voters, designee);
    assert!(application_head(&voters, designee) >= acknowledged.commit_sequence);
}

// req: CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_killed_while_draining_promotes_once() {
    a_designee_killed_at("live-draining").await;
}

// req: CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_killed_offline_promotes_once() {
    a_designee_killed_at("live-offline").await;
}

// req: CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_killed_at_cutover_pending_promotes_once() {
    a_designee_killed_at("live-cutover-pending").await;
}

// req: CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_killed_after_its_cutover_commits_promotes_once() {
    a_designee_killed_at("live-cutover-committed").await;
}

/// ADR-0410 Amendment 4 decisions 1 to 3 and Amendment 3 test 1: after a
/// `Fork`, a member whose store is lost before it crosses the anchor starts
/// empty, still registered at the anchor. It names the anchor incarnation
/// of its applied `Fork` designation, the one the designee's inheritance
/// fact names as predecessor; the designee admits that bootstrap, cuts it on
/// its own incarnation, and the member attaches and counts: the write held
/// for a quorum acknowledgement under the new epoch is released. Before
/// Amendment 4 the designee refused the predecessor lineage as
/// `FOREIGN_LINEAGE`, so the empty member never joined and the write was
/// never released.
// req: CPC-029, CPC-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_with_an_empty_learner_bootstraps_it_and_then_counts_it() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(58).await;
    let held = voters.fixture.root().join("crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    let round = voters.fixture.root().join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    // Start LEARNER genuinely empty before the control plane forms so it holds
    // the applied `Fork` designation with zero acknowledged progress (ADR-0387
    // Amendment 10).
    super::designee_view::empty_store(&voters, LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), first.clone()),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path),
    ];
    voters
        .form(
            &[("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())],
            deadline,
        )
        .await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other_voter = 5 - designee;
    expect_line(
        voters.node(other_voter),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    // Held before crossing, `other_voter` has acknowledged nothing under the
    // new epoch and `LEARNER` is still empty: a write is admitted, unreleased.
    unreleased_on(&voters, designee, 0x73, deadline).await;

    // Restart the empty learner with a join file predating the failover: it
    // names the dead primary and the incarnation the designee forked from.
    let other = LEARNER;
    voters.kill(other);
    std::fs::remove_file(&round).unwrap();
    voters.start(
        other,
        &[("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str())],
    );
    expect_line(voters.node(other), "riffdbd-ready-v1\t", deadline);
    // Promote the bootstrapped learner to replace dead voter 1 so it becomes a
    // counted voter while `other_voter` is still held at `crossing.hold`.
    let mut backoff = PollBackoff::new();
    loop {
        assert!(Instant::now() < deadline, "ReplaceVoter timed out");
        match super::membership::change(
            &voters,
            designee,
            Some(v1::change_cluster_request::Change::ReplaceVoter(
                v1::ClusterVoterReplacement {
                    voter_node_id: 1,
                    learner_node_id: other,
                },
            )),
        )
        .await
        {
            Ok(_) => break,
            Err(v1::ClusterRefusal::LearnerBehind | v1::ClusterRefusal::InProgress) => {
                backoff.pause_async().await;
            }
            Err(err) => panic!("ReplaceVoter refused: {err:?}"),
        }
    }
    // Counted: with `other_voter` still held before crossing, the bootstrapped
    // member alone releases the held write's retry and a fresh write.
    let retried = released_on(&voters, designee, 0x73, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    applied_through(&voters, other, fresh.commit_sequence.unwrap(), deadline).await;
    voters.stop(other);
    voters.kill(other_voter);
    voters.stop(designee);
    let lineage = assert_promoted_once(&voters, designee);
    // The rebuilt store is the designee's incarnation, holding every
    // released commit.
    let history = super::oracle::follower(&voters.fixture.database(name(other)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation()
    );
    assert!(lineage.history_incarnation() > voters.lineage.history_incarnation());
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the rebuilt member holds every released commit"
    );
}

/// ADR-0387 decisions 5 and 6: after the primary of three voters dies, the
/// two survivors designate a new primary whose designation records both
/// survivors' frontier reports and whose store holds the quorum-acknowledged
/// write (RPO 0 in its receipt). The deposed primary, restarted over its own
/// store, releases nothing: every write it answers is refused, never a fresh
/// commit, while the designee keeps admitting; it releases once the
/// surviving voter re-attaches, which it does without operator action, and
/// that voter loses no quorum-acknowledged commit (CPC-007). The learner
/// re-attaches to the new primary too, and holds every released commit in
/// the designee's incarnation (CPC-007). Before its first write the designee
/// registers every other member at its anchor under the control plane's
/// service principal (ADR-0410 decision 4, CPC-012), and restarted it writes
/// no registration again.
// req: REP-005, REP-006, CPC-012, CPC-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_of_three_voters_designate_a_new_primary_after_the_primary_dies() {
    use riffdb_ticketdesk::*;
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(47).await;
    voters.learner_environment = vec![("RIFFDB_TEST_OBSERVE_APPLIED".into(), "1".into())];
    voters.form(&[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    // CPC-007: the surviving voter re-attaches to the new primary without
    // operator action, and the new primary releases the retried write as
    // the original commit under quorum acknowledgement.
    let retried = released_on(&voters, designee, 0x72, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);

    // The deposed primary restarts over its store at its old epoch.
    let deposed = voters.fixture.database(name(1));
    // Its application commit head: a restart and its maintenance write
    // changelog transactions, an admitted command an application commit.
    let deposed_head = || {
        open_primary(&deposed)
            .shared_ports()
            .read_application_frontier()
            .unwrap()
    };
    let before = deposed_head();
    voters.start(1, &[]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    let mut deposed = TicketDeskClient::new(
        within(
            deadline,
            || "connecting to the deposed primary".to_owned(),
            voters.fixture.application_client_for(name(1)),
        )
        .await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    for probe in [0x90_u8, 0x91, 0x92] {
        let attempt = within(
            deadline,
            || format!("the deposed primary's answer to probe {probe:02x}"),
            deposed.create_organization(CreateOrganizationInput {
                name: "deposed probe".into(),
                organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
                idempotency_key: format!("deposed-probe-{probe:02x}"),
            }),
        )
        .await;
        // Refused at admission, before any commit: unavailable, never an
        // unknown outcome of a write it made durable.
        let Err(error) = attempt else {
            panic!("the deposed primary released probe {probe:02x}: {attempt:?}")
        };
        assert!(
            matches!(
                &error,
                riffdb_client_rust::ApplicationClientError::Client(client)
                    if client.public_error().is_some_and(|error| {
                        error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable
                    }) || client.application_error().is_some_and(|error| {
                        error.code() == riffdb_errors::ApplicationErrorCode::StorageUnavailable
                    })
            ),
            "the deposed primary refuses probe {probe:02x} before committing: {error:?}"
        );
    }
    drop(deposed);
    // The designee keeps admitting and releasing writes.
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(1);
    assert_eq!(
        deposed_head(),
        before,
        "the deposed primary committed nothing locally"
    );
    // Idempotent by hold id: restarted, the designee is designated again,
    // finds every registration already written, writes none, and admits.
    voters.stop(designee);
    voters.start(designee, &[]);
    let mut already = 0;
    while already < 2 {
        let line = expect_line(
            voters.node(designee),
            &format!("{OBSERVED}\tregistration\t"),
            deadline,
        );
        // A round may be refused or unavailable while the vote or the
        // coordinator settles; none registers anything again.
        assert!(
            !line.ends_with("\tregistered"),
            "nothing registered again: {line}"
        );
        already += usize::from(line.ends_with("\talready"));
    }
    expect_line(
        voters.node(designee),
        &format!("{OBSERVED}\tregistered\t"),
        deadline,
    );
    let after_restart = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!after_restart.replayed);
    // CPC-007: the learner re-attaches to the new primary without operator
    // action, by crossing the anchor or a rebuild, and is caught up with the
    // released write before it stops.
    let released = after_restart.commit_sequence.expect("a released commit");
    await_member_holds(&voters, LEARNER, released, deadline);
    voters.stop(LEARNER);
    voters.stop(5 - designee);
    voters.stop(designee);
    let lineage = assert_promoted_once(&voters, designee);
    // CPC-007: the re-attached voter and learner are in the designee's
    // incarnation and lost no quorum-acknowledged commit.
    for member in [5 - designee, LEARNER] {
        let history = super::oracle::follower(&voters.fixture.database(name(member)))
            .journal_tail_history()
            .unwrap();
        assert_eq!(
            history.lineage().history_incarnation(),
            lineage.history_incarnation(),
            "member {member} re-attached in the designee's incarnation"
        );
        assert!(
            history
                .tail()
                .frontier()
                .application()
                .map(|head| head.get())
                >= after_restart.commit_sequence,
            "member {member} holds every released commit"
        );
    }
    // CPC-012: before its first write the designee registered every other
    // member, the deposed primary among them, at its anchor, exactly once
    // across both designations.
    assert_registered_at_anchor(&voters, designee, lineage);
}

/// ADR-0387 decision 7: with all three voters live, the writing primary's
/// lease stays credited across several lease durations. Every write is
/// released on its first attempt, never `OutcomeUnknown`, and neither
/// follower reports a designation or exits while it writes.
// req: CPC-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_live_voters_keep_a_writing_primary_leased() {
    use riffdb_ticketdesk::*;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(46).await;
    voters.form(&[], deadline).await;
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    // Eight of the fixture's 1.5-second lease durations.
    let span = Duration::from_secs(12);
    let started = Instant::now();
    let mut released = 0_u32;
    for probe in 0x80_u8..=0xff {
        if started.elapsed() >= span {
            break;
        }
        let result = client
            .create_organization(CreateOrganizationInput {
                name: "leased probe".into(),
                organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
                idempotency_key: format!("leased-probe-{probe:02x}"),
            })
            .await
            .unwrap_or_else(|error| panic!("probe {probe:02x} was not released: {error:?}"));
        assert!(!result.replayed);
        released += 1;
        // Each follower's lines in the gap: no designation, no failure.
        for id in [2, 3] {
            match seen(voters.node(id), Duration::from_millis(100)) {
                Seen::Line(line) => assert!(
                    !line.starts_with("riffdbd-test-failure-v1")
                        && !line.starts_with(&format!("{OBSERVED}\tdesignation\t")),
                    "node {id} while the primary writes: {line}"
                ),
                Seen::Exited => panic!("node {id} exited"),
                Seen::Quiet => {}
            }
        }
    }
    assert!(
        started.elapsed() >= span,
        "the probes ran out after {released} writes before the span"
    );
    for id in [3, 2, 1] {
        voters.stop(id);
    }
}

/// The terminal receipt of offline maintenance `operation`, read through the
/// public API until it ends or `deadline` passes.
async fn maintenance_ended(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &riffdb_client_rust::CallMetadata,
    operation: &[u8],
    deadline: Instant,
) -> v1::OfflineMaintenanceOperation {
    let mut last = None;
    loop {
        assert!(
            Instant::now() < deadline,
            "maintenance never ended; last observed {last:?}"
        );
        let observed = client
            .get_offline_maintenance_operation(
                v1::GetOfflineMaintenanceOperationRequest {
                    request_id: fresh_request_id(),
                    operation_id: operation.to_vec(),
                },
                admin,
            )
            .await;
        let seen = match &observed {
            Ok(v1::GetOfflineMaintenanceOperationResponse {
                result: Some(v1::get_offline_maintenance_operation_response::Result::Found(receipt)),
            }) => format!("kind {} phase {}", receipt.kind, receipt.phase),
            other => format!("{other:?}"),
        };
        last = Some(seen);
        if let Ok(v1::GetOfflineMaintenanceOperationResponse {
            result: Some(v1::get_offline_maintenance_operation_response::Result::Found(receipt)),
        }) = observed
        {
            assert_ne!(
                receipt.phase,
                v1::OfflineMaintenancePhase::FailedClosed as i32,
                "maintenance failed closed with class {}",
                receipt.failure
            );
            if receipt.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
                return receipt;
            }
        }
        // Each observation is one bounded round trip; a refused or pending
        // answer is read again until the receipt completes.
        tokio::task::yield_now().await;
    }
}

/// Every file under `root` with its bytes.
pub(super) fn files_under(root: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            // The test kit's own bounded daemon log (and its rotated sibling)
            // records every start, refused or not; it is not the node's.
            let kit_log = path
                .file_name()
                .and_then(|file| file.to_str())
                .is_some_and(|file| file.contains(".stderr.log"));
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                pending.push(path);
            } else if !kit_log {
                files.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    files
}

/// The live designation cutover records the designee's `Primary` role
/// state for its store, exactly as an operator's live promotion does. An
/// in-place restore on a node hosting the control plane completes (the
/// plane keeps no handle on the stopped graph's store), and makes a new
/// store, so the existing role-state rule applies unchanged: the next start
/// refuses the role state written for the store the backup replaced, before
/// it serves, and changes nothing.
// req: REP-011, CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restored_designation_promoted_store_follows_the_role_state_rules() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(46).await;
    voters.form(&[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x74, deadline).await;
    assert!(!acknowledged.replayed);
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    assert!(
        !released_on(&voters, designee, 0x75, deadline)
            .await
            .replayed
    );
    let role_state = voters
        .fixture
        .data_directory(name(designee))
        .join("replication-role-state-v1.json");
    let written = std::fs::read(&role_state).expect("the live cutover records the role");

    let mut client = voters.fixture.client(name(designee)).await;
    let backup = fresh_request_id();
    let started = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: fresh_request_id(),
                operation_id: backup.clone(),
                backup_name: "designated-backup".into(),
            },
            &voters.admin,
        )
        .await
        .unwrap();
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let created = maintenance_ended(
        &mut client,
        &voters.admin,
        &backup,
        Instant::now() + Duration::from_secs(60),
    )
    .await;
    assert_eq!(
        created.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32
    );
    let restore = fresh_request_id();
    let started =
        client
            .restore_offline_backup(
                v1::RestoreOfflineBackupRequest {
                    request_id: fresh_request_id(),
                    operation_id: restore.clone(),
                    backup_name: "designated-backup".into(),
                    replacement_confirmation:
                        v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
                            as i32,
                },
                &voters.admin,
            )
            .await
            .unwrap();
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let restored = maintenance_ended(
        &mut client,
        &voters.admin,
        &restore,
        Instant::now() + Duration::from_secs(60),
    )
    .await;
    assert_eq!(
        restored.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32,
        "the restore completes"
    );
    drop(client);
    voters.stop(other);
    voters.stop(designee);
    assert_eq!(
        std::fs::read(&role_state).unwrap(),
        written,
        "the restore leaves the role state of the replaced store"
    );

    let before = files_under(voters.fixture.root());
    voters.start(designee, &[]);
    let refused = voters
        .node(designee)
        .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
        .unwrap();
    assert_eq!(
        refused, "riffdbd-test-failure-v1\tkind=config reason=role_state_of_another_store",
        "the role state of the replaced store is refused before the node serves"
    );
    assert!(
        !voters.nodes[usize::try_from(designee - 1).unwrap()]
            .take()
            .unwrap()
            .wait_for_exit(STARTUP_TIMEOUT)
            .unwrap()
            .status
            .success()
    );
    assert_eq!(
        before,
        files_under(voters.fixture.root()),
        "a refused start changes nothing"
    );
}

/// CPC-005 and CPC-008: a write admitted and made durable while the primary
/// is leased, whose release comes only after its lease ended, returns
/// `OutcomeUnknown`; the same key then recovers the committed outcome. The
/// seed holds its read-index gate (local acknowledgement releases through
/// it) and its lease renewal by the fixture's explicit file hooks, so the
/// lease ends although every heartbeat succeeds; each hook reports when it
/// takes effect.
// req: CPC-005, CPC-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_after_lease_expiry_is_outcome_unknown() {
    use riffdb_ticketdesk::*;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(47, false).await;
    let gate = voters.fixture.root().join("gate.hold");
    let lease = voters.fixture.root().join("lease.hold");
    let gate_hold = gate.to_str().unwrap().to_owned();
    let lease_hold = lease.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[
                ("RIFFDB_TEST_GATE_HOLD", gate_hold.as_str()),
                ("RIFFDB_TEST_LEASE_HOLD", lease_hold.as_str()),
            ],
            &[],
            deadline,
        )
        .await;
    std::fs::write(&gate, b"").unwrap();
    std::fs::write(&lease, b"").unwrap();
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let input = CreateOrganizationInput {
        name: "lease expiry".into(),
        organization_id: riffdb_app_baseline_core::format_uuid([0x76; 16]),
        idempotency_key: "lease-expiry-probe".into(),
    };
    let held = input.clone();
    let write = tokio::spawn(async move { client.create_organization(held).await });
    // The write is durable and waits for its release at the held gate.
    expect_line(voters.node(1), &format!("{OBSERVED}\tgate-held"), deadline);
    // The held lease ends on the lease clock.
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tlease-expired"),
        deadline,
    );
    std::fs::remove_file(&gate).unwrap();
    let released = write.await.unwrap();
    assert!(
        matches!(
            &released,
            Err(riffdb_client_rust::ApplicationClientError::Client(
                riffdb_client_rust::ClientError::OutcomeUnknown(_)
            ))
        ) || matches!(
            &released,
            Err(riffdb_client_rust::ApplicationClientError::Client(client))
                if client.public_error().map(|public| public.kind())
                    == Some(riffdb_errors::PublicErrorKind::OutcomeUnknown)
                    || client.application_error().map(|error| error.code())
                        == Some(riffdb_errors::ApplicationErrorCode::OutcomeUnknown)
        ),
        "a release after the lease ended is OutcomeUnknown: {released:?}"
    );
    // Renewal resumes; the same key recovers the committed outcome.
    std::fs::remove_file(&lease).unwrap();
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(2).unwrap(),
    );
    let recovered = loop {
        match client.create_organization(input.clone()).await {
            Ok(result) => break result,
            Err(error) => assert!(Instant::now() < deadline, "never recovered: {error:?}"),
        }
    };
    assert!(
        recovered.replayed,
        "the same key replays the committed write"
    );
    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
}

/// ADR-0387 decision 5 and ADR-0070: a primary whose control-plane admission
/// is closed cannot audit, so it admits no audited request. The seed's lease
/// is held until it ends; it refuses writes retryably, and a restarted voter
/// opens member streams to it for longer than eight backoff intervals (until
/// the voter reports the refusals it keeps meeting, `RDB-LOG-0309`), each
/// refused `UNAVAILABLE` before its `StreamChangelog` audit. The seed keeps
/// serving: once renewal resumes it releases a write. Before the fix each
/// stream open reached the writer, whose closed admission refused its audit
/// as transient storage unavailability; eight in a row stopped the seed's
/// runtime for good (`RDB-LOG-0005`, `AuditUnavailable`), so any lapse of
/// admission long enough for its members to retry, as on a restart or a
/// partition, cost the cluster its primary.
// req: CPC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_without_admission_refuses_audited_requests_and_keeps_serving() {
    use riffdb_ticketdesk::*;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(65, false).await;
    let lease = voters.fixture.root().join("lease.hold");
    let lease_hold = lease.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[("RIFFDB_TEST_LEASE_HOLD", lease_hold.as_str())],
            &[],
            deadline,
        )
        .await;
    std::fs::write(&lease, b"").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tlease-expired"),
        deadline,
    );
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    for attempt in 0..3_u8 {
        let refused = client
            .create_organization(CreateOrganizationInput {
                name: format!("refused {attempt}"),
                organization_id: riffdb_app_baseline_core::format_uuid([0x80 + attempt; 16]),
                idempotency_key: format!("refused-without-admission-{attempt}"),
            })
            .await;
        assert!(
            matches!(
                &refused,
                Err(riffdb_client_rust::ApplicationClientError::Client(client))
                    if client.public_error().map(|public| public.kind())
                        == Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
                        || client.application_error().map(|error| error.code())
                            == Some(riffdb_errors::ApplicationErrorCode::StorageUnavailable)
            ),
            "write {attempt} without admission is refused retryably: {refused:?}"
        );
    }
    // A restarted voter retries its member stream against the seed until it
    // reports the refusals it keeps meeting: more than eight opens.
    voters.kill(2);
    voters.start_logged(2, &[]);
    let refusing = loop {
        let records = voters.records(2, "RDB-LOG-0309");
        if let Some(record) = records.first() {
            break record.clone();
        }
        assert!(
            Instant::now() < deadline,
            "the voter never reported refusals"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        refusing["attributes"]["refusing_for_ms"].as_u64().unwrap() >= 15_000,
        "refused for longer than eight backoff intervals: {refusing}"
    );
    // Renewal resumes; the seed admits and releases a write.
    std::fs::remove_file(&lease).unwrap();
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(2).unwrap(),
    );
    let input = CreateOrganizationInput {
        name: "admitted again".into(),
        organization_id: riffdb_app_baseline_core::format_uuid([0x7f; 16]),
        idempotency_key: "admitted-again".into(),
    };
    let admitted = (Instant::now() + Duration::from_secs(60)).min(deadline);
    let released = loop {
        match client.create_organization(input.clone()).await {
            Ok(result) => break result,
            Err(error) => assert!(
                Instant::now() < admitted,
                "the seed never admitted a write again: {error:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(!released.replayed);
    assert_no_audit_failure(&voters);
    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
}

/// The seed logged no audit failure: no `ServiceAuditUnavailable` event and
/// no stopped runtime (`RDB-LOG-0005`).
fn assert_no_audit_failure(voters: &Voters) {
    let log = std::fs::read_to_string(voters.fixture.stderr_log(name(1))).unwrap_or_default();
    assert!(
        !log.contains("ServiceAuditUnavailable"),
        "the seed counted an audit failure"
    );
    assert!(
        !log.contains("RDB-LOG-0005"),
        "the seed stopped its runtime"
    );
}

/// ADR-0387 Amendment 1 item 4: admission can close after the service
/// admitted an audited request and before its audit append. Twelve audited
/// `GetStatistics` requests are parked after the service's check (the
/// `RIFFDB_TEST_AUDIT_PARK` hook), the seed's lease is then held until it
/// ends, and the requests are released. The writer refuses each audit as its
/// admission is closed, and each is answered retryable `UNAVAILABLE`. That
/// refusal is no audit failure: the seed logs no `ServiceAuditUnavailable`
/// and no `RDB-LOG-0005`, its runtime keeps running, and it releases a write
/// once renewal resumes. Before the fix each refusal counted as a
/// request-scoped audit failure, and the eighth stopped the runtime.
// req: CPC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_losing_admission_with_audits_in_flight_keeps_serving() {
    use riffdb_ticketdesk::*;
    const PARKED: usize = 12;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(66, false).await;
    let lease = voters.fixture.root().join("lease.hold");
    let lease_hold = lease.to_str().unwrap().to_owned();
    let park = voters.fixture.root().join("audit.park");
    let park_path = park.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[
                ("RIFFDB_TEST_LEASE_HOLD", lease_hold.as_str()),
                ("RIFFDB_TEST_AUDIT_PARK", park_path.as_str()),
            ],
            &[],
            deadline,
        )
        .await;
    std::fs::write(&park, b"").unwrap();
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..PARKED {
        let mut client = voters.fixture.client(name(1)).await;
        let admin = voters.admin.clone();
        requests.spawn(async move {
            client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &admin,
                )
                .await
        });
    }
    let mut parked = 0;
    while parked < PARKED {
        let line = expect_line(
            voters.node(1),
            "riffdb-service-fixture-v1\taudit-parked",
            deadline,
        );
        assert_eq!(line, "riffdb-service-fixture-v1\taudit-parked");
        parked += 1;
    }
    // Admission closes with every request past the service's check.
    std::fs::write(&lease, b"").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tlease-expired"),
        deadline,
    );
    std::fs::remove_file(&park).unwrap();
    while let Some(answer) = within(
        deadline,
        || "a parked request".to_owned(),
        requests.join_next(),
    )
    .await
    {
        let refused = answer
            .unwrap()
            .expect_err("an audit refused while admission is closed");
        let riffdb_client_rust::ClientError::Public(refused) = refused else {
            panic!("a public refusal: {refused:?}")
        };
        assert_eq!(
            refused.kind(),
            riffdb_errors::PublicErrorKind::StorageUnavailable,
            "{refused:?}"
        );
    }
    // Renewal resumes; the seed's runtime still runs and releases a write.
    std::fs::remove_file(&lease).unwrap();
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(2).unwrap(),
    );
    let input = CreateOrganizationInput {
        name: "admitted after closing".into(),
        organization_id: riffdb_app_baseline_core::format_uuid([0x7e; 16]),
        idempotency_key: "admitted-after-closing".into(),
    };
    let released = loop {
        match client.create_organization(input.clone()).await {
            Ok(result) => break result,
            Err(error) => assert!(
                Instant::now() < deadline,
                "the seed never admitted a write again: {error:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(!released.replayed);
    assert_no_audit_failure(&voters);
    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
}

/// Every line `process` has already printed, read without waiting longer
/// than one short slice per line.
fn printed(process: &ChildProcessController) -> Vec<String> {
    let mut lines = Vec::new();
    while let Ok(line) = process.wait_for_readiness("riffdb", Duration::from_millis(50)) {
        lines.push(line);
    }
    lines
}

/// No designation attempt `lines` record reached `Operator` or `Failed`.
fn assert_no_operator_or_failed(id: u64, lines: &[String]) {
    for line in lines {
        assert!(
            !(line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                && (line.ends_with("\tOperator") || line.ends_with("\tFailed"))),
            "node {id} after the blip: {line}"
        );
    }
}

/// ADR-0402 and ADR-0403 over real daemons, under local acknowledgement:
/// both followers are stopped cleanly and restarted, then the primary hands
/// leadership to a follower while every head is equal. The new leader
/// prefers the tied latest designee and transfers back, and the primary
/// continues by `Continue`, stepping its epoch with its incarnation kept; no
/// node reaches an `Operator` or `Failed` outcome. The primary then releases
/// a new write, and both followers hold it on their own stores, which were
/// never bootstrapped again (the same store instances).
///
/// Before the fix, each restarted follower's source refused its open stream
/// as stale-epoch when leadership moved; the follower dropped its store's
/// writer, its runtime stopped and its database went offline, so its control
/// endpoint answered unavailable, the continued primary's lease expired and
/// the followers' own designations failed.
// req: CPC-027, CPC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continued_primary_writes_after_a_leadership_blip_without_reattaching_followers() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(48, false).await;
    let transfer = voters.fixture.root().join("transfer");
    let transfer_path = transfer.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[("RIFFDB_TEST_TRANSFER", transfer_path.as_str())],
            &[],
            deadline,
        )
        .await;
    let before = released_on(&voters, 1, 0x78, deadline).await;
    assert!(!before.replayed);
    // Each follower's store instance, read while it is stopped; a restart
    // keeps the store, where a new bootstrap would make a new one.
    let mut instances = [None, None];
    for (slot, id) in instances.iter_mut().zip([2, 3]) {
        voters.stop(id);
        *slot = riffdb_storage_redb::probe_store_identity(voters.fixture.database(name(id)))
            .unwrap()
            .unwrap()
            .store_instance;
        voters.start(id, &[]);
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tstarted\t{id}"),
            deadline,
        );
    }
    std::fs::write(&transfer, b"2").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\ttransferred\t2"),
        deadline,
    );
    // The primary designates itself again in a later term.
    let designated = loop {
        let line = expect_line(
            voters.node(1),
            &format!("{OBSERVED}\tdesignation\t"),
            deadline,
        );
        assert_no_operator_or_failed(1, std::slice::from_ref(&line));
        if line.ends_with("\tDesignated") {
            break line;
        }
    };
    std::fs::remove_file(&transfer).unwrap();
    let after = released_on(&voters, 1, 0x79, deadline).await;
    assert!(!after.replayed, "a new write after the blip: {designated}");
    assert!(after.commit_sequence > before.commit_sequence);
    // Each follower applies the new write: its own Stats report it.
    let written = after.commit_sequence.expect("a committed write");
    for id in [2, 3] {
        let mut client = voters.fixture.client(name(id)).await;
        loop {
            assert!(
                Instant::now() < deadline,
                "follower {id} never applied the write"
            );
            // A follower whose database left service answers unavailable;
            // that is the defect, never a reason to keep waiting.
            let stats = client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &voters.admin,
                )
                .await
                .unwrap_or_else(|error| panic!("follower {id} stats: {error:?}"));
            let applied = Some(stats)
                .and_then(|stats| stats.replication)
                .and_then(|replication| replication.applied_frontier)
                .and_then(|frontier| frontier.application)
                .and_then(|position| position.position);
            if matches!(
                applied,
                Some(v1::frontier_position::Position::AppliedThrough(through)) if through >= written
            ) {
                break;
            }
        }
    }
    // No node reached an `Operator` or `Failed` outcome after the blip.
    for id in [1, 2, 3] {
        assert_no_operator_or_failed(id, &printed(voters.node(id)));
    }
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    let primary = open_primary(&voters.fixture.database(name(1)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert_eq!(
        primary.history_incarnation(),
        voters.lineage.history_incarnation(),
        "Continue keeps the incarnation"
    );
    assert!(
        primary.leadership_epoch() > voters.lineage.leadership_epoch(),
        "the epoch stepped"
    );
    for (id, instance) in [2, 3].into_iter().zip(instances) {
        assert_eq!(
            riffdb_storage_redb::probe_store_identity(voters.fixture.database(name(id)))
                .unwrap()
                .unwrap()
                .store_instance,
            instance,
            "follower {id} was never bootstrapped again"
        );
        let history = super::oracle::follower(&voters.fixture.database(name(id)))
            .journal_tail_history()
            .unwrap();
        assert_eq!(
            history.lineage().history_incarnation(),
            primary.history_incarnation()
        );
        assert_eq!(
            history.lineage().leadership_epoch(),
            primary.leadership_epoch(),
            "follower {id} applied the step"
        );
        assert!(
            history.tail().frontier().application().map(|s| s.get()) >= Some(written),
            "follower {id} holds the write released after the blip"
        );
    }
}

/// ADR-0403 decision 6 over real daemons, deterministically: node 2 installs
/// its bootstrap and its attaching open is held, across its restart under
/// the control plane, while leadership moves to
/// node 3 and back, so its vote moves above the epoch of the lineage its
/// bootstrap installed and the primary steps its epoch by `Continue`. Once
/// released, node 2 acknowledges nothing below its vote: it tails across the
/// step, attaches at the later point of the primary's history it reached,
/// and applies a write the primary releases after the blip, without its
/// receiver ever ending.
///
/// Before the fix, the held attachment acknowledged only at its bootstrap's
/// fence, which its vote fences, so it refused every open and never applied
/// another frame.
// req: CPC-027, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joiner_whose_vote_moves_before_it_attaches_tails_across_the_step_then_attaches() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    // Node 2 bootstraps before the plane with its attaching open held, so
    // it joins the plane with its attachment pending.
    let mut voters = Voters::prepare_holding(56, false, true).await;
    let transfer = voters.fixture.root().join("transfer");
    let transfer_path = transfer.to_str().unwrap().to_owned();
    let hold = voters.attach_hold();
    let hold_path = hold.to_str().unwrap().to_owned();
    voters.start(1, &[("RIFFDB_TEST_TRANSFER", transfer_path.as_str())]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    voters.start(2, &[("RIFFDB_TEST_ATTACH_HOLD", hold_path.as_str())]);
    voters.start(3, &[]);
    // Node 2 reopens its store, and reaches its held open, as it starts:
    // either line may come first.
    let mut awaited = vec![
        format!("{OBSERVED}\tstarted\t2"),
        format!("{OBSERVED}\tattach-held"),
    ];
    while !awaited.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "node 2 never printed {awaited:?}");
        if let Ok(line) = voters.node(2).wait_for_readiness("riffdb", remaining) {
            awaited.retain(|wanted| !line.starts_with(wanted.as_str()));
        }
    }
    expect_line(voters.node(3), &format!("{OBSERVED}\tstarted\t3"), deadline);
    expect_formed_and_designated(voters.node(1), 3, deadline);
    let before = released_on(&voters, 1, 0x7a, deadline).await;
    assert!(!before.replayed);
    // Leadership moves to node 3, which transfers back to the tied latest
    // designee: node 2 votes in each later term while its attachment waits.
    std::fs::write(&transfer, b"3").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\ttransferred\t3"),
        deadline,
    );
    loop {
        let line = expect_line(
            voters.node(1),
            &format!("{OBSERVED}\tdesignation\t"),
            deadline,
        );
        assert_no_operator_or_failed(1, std::slice::from_ref(&line));
        if line.ends_with("\tDesignated") {
            break;
        }
    }
    std::fs::remove_file(&transfer).unwrap();
    let after = released_on(&voters, 1, 0x7b, deadline).await;
    assert!(!after.replayed);
    let written = after.commit_sequence.expect("a committed write");
    std::fs::remove_file(&hold).unwrap();
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tattach-released"),
        deadline,
    );
    let mut client = voters.fixture.client(name(2)).await;
    loop {
        assert!(
            Instant::now() < deadline,
            "node 2 never applied the write released after the blip"
        );
        let stats = match client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                &voters.admin,
            )
            .await
        {
            Ok(stats) => stats,
            // Its listener is bound while its generation still starts.
            Err(riffdb_client_rust::ClientError::Public(refused))
                if refused.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable =>
            {
                continue;
            }
            Err(error) => panic!("node 2 stats: {error:?}"),
        };
        let applied = Some(stats)
            .and_then(|stats| stats.replication)
            .and_then(|replication| replication.applied_frontier)
            .and_then(|frontier| frontier.application)
            .and_then(|position| position.position);
        if matches!(
            applied,
            Some(v1::frontier_position::Position::AppliedThrough(through)) if through >= written
        ) {
            break;
        }
    }
    for id in [1, 2, 3] {
        let lines = printed(voters.node(id));
        assert_no_operator_or_failed(id, &lines);
        // Node 2's receiver never ended after its release: it tailed and
        // attached on the store its bootstrap installed.
        assert!(
            id != 2 || !lines.iter().any(|line| line.contains("follower-ended")),
            "node 2's receiver ended: {lines:?}"
        );
    }
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    let primary = open_primary(&voters.fixture.database(name(1)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert!(primary.leadership_epoch() > voters.lineage.leadership_epoch());
    let history = super::oracle::follower(&voters.fixture.database(name(2)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().leadership_epoch(),
        primary.leadership_epoch(),
        "node 2 applied the step"
    );
    assert!(history.tail().frontier().application().map(|s| s.get()) >= Some(written));
}

/// ADR-0403 decision 6 across a restart: node 2's pending attachment tails
/// across the primary's epoch step, so its store's lineage is at the later
/// epoch while its bootstrap manifest, still retained, names the earlier
/// one; its attaching open is then held and node 2 is stopped cleanly. On
/// restart it reopens that store and attaches at the later point, never
/// bootstrapping again, and applies a write released after the restart.
///
/// Before the fix the reopen required the store's lineage to continue into
/// the retained manifest's, the wrong way round under a control plane
/// (where the store's own lineage governs), refused the store as corrupt,
/// fell back to a bootstrap, and the source refused that as
/// `bootstrap_not_permitted`.
// req: CPC-027, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joiner_restarted_after_tailing_across_a_step_with_its_attachment_pending_reopens_its_store()
 {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_holding(57, false, true).await;
    let transfer = voters.fixture.root().join("transfer");
    let transfer_path = transfer.to_str().unwrap().to_owned();
    let hold = voters.attach_hold();
    let hold_path = hold.to_str().unwrap().to_owned();
    voters.start(1, &[("RIFFDB_TEST_TRANSFER", transfer_path.as_str())]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    voters.start(2, &[("RIFFDB_TEST_ATTACH_HOLD", hold_path.as_str())]);
    voters.start(3, &[]);
    let mut awaited = vec![
        format!("{OBSERVED}\tstarted\t2"),
        format!("{OBSERVED}\tattach-held"),
    ];
    while !awaited.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "node 2 never printed {awaited:?}");
        if let Ok(line) = voters.node(2).wait_for_readiness("riffdb", remaining) {
            awaited.retain(|wanted| !line.starts_with(wanted.as_str()));
        }
    }
    expect_line(voters.node(3), &format!("{OBSERVED}\tstarted\t3"), deadline);
    expect_formed_and_designated(voters.node(1), 3, deadline);
    assert!(!released_on(&voters, 1, 0x7c, deadline).await.replayed);
    // The primary steps its epoch by `Continue` while node 2 waits.
    std::fs::write(&transfer, b"3").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\ttransferred\t3"),
        deadline,
    );
    loop {
        let line = expect_line(
            voters.node(1),
            &format!("{OBSERVED}\tdesignation\t"),
            deadline,
        );
        assert_no_operator_or_failed(1, std::slice::from_ref(&line));
        if line.ends_with("\tDesignated") {
            break;
        }
    }
    std::fs::remove_file(&transfer).unwrap();
    assert!(!released_on(&voters, 1, 0x7d, deadline).await.replayed);
    // Released for one open, node 2 tails across the step without
    // acknowledging; the fixture re-arms the hold before that open proceeds,
    // so its next open, the attaching one, is held again before it is sent.
    std::fs::write(&hold, b"release-one").unwrap();
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tattach-released"),
        deadline,
    );
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tattach-held"),
        deadline,
    );
    voters.stop(2);
    let store = voters.fixture.database(name(2));
    let instance = riffdb_storage_redb::probe_store_identity(&store)
        .unwrap()
        .unwrap()
        .store_instance;
    let tailed = super::oracle::follower(&store)
        .journal_tail_history()
        .unwrap();
    assert!(
        tailed.lineage().leadership_epoch() > voters.lineage.leadership_epoch(),
        "node 2 tailed across the step before it was stopped"
    );
    std::fs::remove_file(&hold).unwrap();

    // Restarted, node 2 reopens its store and attaches at the later point.
    voters.start(2, &[]);
    expect_line(voters.node(2), &format!("{OBSERVED}\tstarted\t2"), deadline);
    let after = released_on(&voters, 1, 0x7e, deadline).await;
    assert!(!after.replayed);
    let written = after.commit_sequence.expect("a committed write");
    let mut client = voters.fixture.client(name(2)).await;
    loop {
        assert!(Instant::now() < deadline, "node 2 never applied the write");
        let stats = match client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                &voters.admin,
            )
            .await
        {
            Ok(stats) => stats,
            // Its listener is bound while its generation still starts.
            Err(riffdb_client_rust::ClientError::Public(refused))
                if refused.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable =>
            {
                continue;
            }
            Err(error) => panic!("node 2 stats: {error:?}"),
        };
        let applied = Some(stats)
            .and_then(|stats| stats.replication)
            .and_then(|replication| replication.applied_frontier)
            .and_then(|frontier| frontier.application)
            .and_then(|position| position.position);
        if matches!(
            applied,
            Some(v1::frontier_position::Position::AppliedThrough(through)) if through >= written
        ) {
            break;
        }
    }
    for id in [1, 2, 3] {
        assert_no_operator_or_failed(id, &printed(voters.node(id)));
    }
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(
        riffdb_storage_redb::probe_store_identity(&store)
            .unwrap()
            .unwrap()
            .store_instance,
        instance,
        "node 2 was never bootstrapped again"
    );
}

/// Waits until node `id` serves a read that has applied `written`; its
/// listener answers `StorageUnavailable` while its generation still starts.
pub(super) async fn applied_through(voters: &Voters, id: u64, written: u64, deadline: Instant) {
    loop {
        assert!(
            Instant::now() < deadline,
            "node {id} never applied {written}"
        );
        let Some(mut client) = voters.fixture.try_client(name(id)).await else {
            tokio::task::yield_now().await;
            continue;
        };
        let stats = match client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                &voters.admin,
            )
            .await
        {
            Ok(stats) => stats,
            Err(riffdb_client_rust::ClientError::Public(refused))
                if refused.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable =>
            {
                tokio::task::yield_now().await;
                continue;
            }
            Err(error) => panic!("node {id} stats: {error:?}"),
        };
        if matches!(
            stats
                .replication
                .and_then(|replication| replication.applied_frontier)
                .and_then(|frontier| frontier.application)
                .and_then(|position| position.position),
            Some(v1::frontier_position::Position::AppliedThrough(through)) if through >= written
        ) {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// ADR-0410 decision 2 with a bootstrap attachment still pending: node 2
/// installed its bootstrap before the plane, tailed across the primary's
/// `Continue` step without acknowledging, so its bootstrap manifest is still
/// retained, and holds the primary's whole head when the primary dies. Node
/// 3 is designated by a `Fork` (node 2 starts no term). Node 2's next open
/// is answered with the anchor alone at its tail: it crosses the anchor in
/// place, restarts its follower over the crossed store, re-attaches in the
/// designee's incarnation without a bootstrap, and applies a write the
/// designee releases.
///
/// Before the fix the restart refused the retained manifest of the
/// predecessor incarnation as corrupt, fell back to a bootstrap the
/// designee refused as `STALE_EPOCH`, and quarantined the generation.
// req: CPC-011, CPC-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_with_its_attachment_pending_crosses_a_fork_and_restarts_its_follower() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_holding(58, true, true).await;
    let transfer = voters.fixture.root().join("transfer");
    let transfer_path = transfer.to_str().unwrap().to_owned();
    let hold = voters.attach_hold();
    let hold_path = hold.to_str().unwrap().to_owned();
    let election = voters.fixture.root().join("election.hold");
    let election_path = election.to_str().unwrap().to_owned();
    voters.start(1, &[("RIFFDB_TEST_TRANSFER", transfer_path.as_str())]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    voters.start(
        2,
        &[
            ("RIFFDB_TEST_ATTACH_HOLD", hold_path.as_str()),
            ("RIFFDB_TEST_ELECTION_HOLD", election_path.as_str()),
        ],
    );
    voters.start(3, &[]);
    let mut awaited = vec![
        format!("{OBSERVED}\tstarted\t2"),
        format!("{OBSERVED}\tattach-held"),
    ];
    while !awaited.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "node 2 never printed {awaited:?}");
        if let Ok(line) = voters.node(2).wait_for_readiness("riffdb", remaining) {
            awaited.retain(|wanted| !line.starts_with(wanted.as_str()));
        }
    }
    expect_line(voters.node(3), &format!("{OBSERVED}\tstarted\t3"), deadline);
    expect_formed_and_designated(voters.node(1), 3, deadline);
    assert!(!released_on(&voters, 1, 0x7c, deadline).await.replayed);
    // The primary steps its epoch by `Continue` while node 2 waits.
    std::fs::write(&transfer, b"3").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\ttransferred\t3"),
        deadline,
    );
    loop {
        let line = expect_line(
            voters.node(1),
            &format!("{OBSERVED}\tdesignation\t"),
            deadline,
        );
        assert_no_operator_or_failed(1, std::slice::from_ref(&line));
        if line.ends_with("\tDesignated") {
            break;
        }
    }
    std::fs::remove_file(&transfer).unwrap();
    let head = released_on(&voters, 1, 0x7d, deadline).await;
    assert!(!head.replayed);
    let head = head.commit_sequence.expect("a committed write");
    // Released for one open, node 2 tails across the step to the primary's
    // head without acknowledging; the fixture re-arms the hold before that
    // open proceeds, so its next open, the attaching one, is held again.
    std::fs::write(&hold, b"release-one").unwrap();
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tattach-released"),
        deadline,
    );
    applied_through(&voters, 2, head, deadline).await;
    applied_through(&voters, 3, head, deadline).await;
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tattach-held"),
        deadline,
    );

    // The primary dies; node 3 is designated by a `Fork` at the head both
    // survivors hold.
    std::fs::write(&election, b"").unwrap();
    voters.kill(1);
    loop {
        let line = expect_line(
            voters.node(3),
            &format!("{OBSERVED}\tdesignation\t"),
            deadline,
        );
        assert_no_operator_or_failed(3, std::slice::from_ref(&line));
        if line.ends_with("\tDesignated") {
            break;
        }
    }
    std::fs::remove_file(&election).unwrap();
    std::fs::remove_file(&hold).unwrap();
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tfollower-restarted\tOk(())"),
        deadline,
    );
    let after = released_on(&voters, 3, 0x7e, deadline).await;
    assert!(!after.replayed);
    let written = after.commit_sequence.expect("a committed write");
    applied_through(&voters, 2, written, deadline).await;
    let store = voters.fixture.database(name(2));
    voters.stop(2);
    voters.stop(3);
    let designee = open_primary(&voters.fixture.database(name(3)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    let crossed = super::oracle::follower(&store)
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        crossed.lineage().history_incarnation(),
        designee.history_incarnation(),
        "node 2 re-attached in the designee's incarnation"
    );
    assert!(crossed.tail().frontier().application().map(|s| s.get()) >= Some(written));
}

/// A retained receipt: its sequence, attribution and, for an epoch step,
/// (from-epoch, to-epoch).
pub(super) type RetainedReceipt = (
    u64,
    riffdb_storage_api::ChangelogAttributionV3,
    Option<(u64, u64)>,
);

/// Every receipt retained in the stopped store at `path`, in order.
pub(super) fn retained_receipts(path: &std::path::Path) -> Vec<RetainedReceipt> {
    use riffdb_storage_api::{ChangelogAttributionV3, OwnedSnapshotReader as _};
    let ports = open_primary(path);
    let pin = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .unwrap();
    let start = pin.at(pin.history().minimum_resume()).unwrap();
    let mut receipts = pin.receipts_after(&start).unwrap();
    let mut retained = Vec::new();
    while let Some(receipt) = receipts.next_receipt().unwrap() {
        let step = (receipt.attribution() == ChangelogAttributionV3::EpochStep).then(|| {
            let step = riffdb_storage_redb::archive_epoch_step_of_receipt_v1(&receipt).unwrap();
            (step.from_epoch().get(), step.to_epoch().get())
        });
        retained.push((
            receipt.binding().sequence.get(),
            receipt.attribution(),
            step,
        ));
    }
    retained
}

/// ADR-0403 decisions 3 and 5 over real daemons: the primary hands
/// leadership away and back, applies its own `Continue` designation, and is
/// killed (an abort) before it writes the step. It restarts over the same
/// store and environment, steps once, and releases a new write. Every
/// retained step leaves the previous boundary's epoch for a higher one, no
/// to-epoch repeats, and the store's lineage is the last step's epoch.
// req: CPC-027
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_killed_between_designation_and_step_steps_once_on_restart() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(49, false).await;
    let transfer = voters.fixture.root().join("transfer");
    let transfer_path = transfer.to_str().unwrap().to_owned();
    let abort = voters.fixture.root().join("step-abort");
    let abort_path = abort.to_str().unwrap().to_owned();
    let seed = [
        ("RIFFDB_TEST_TRANSFER", transfer_path.as_str()),
        ("RIFFDB_TEST_STEP_ABORT", abort_path.as_str()),
    ];
    voters.form_with(&seed, &[], deadline).await;
    let before = released_on(&voters, 1, 0x7a, deadline).await;
    assert!(!before.replayed);
    // Armed only now: the seed's first designation has already stepped.
    std::fs::write(&abort, b"").unwrap();
    std::fs::write(&transfer, b"2").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\ttransferred\t2"),
        deadline,
    );
    expect_line(
        voters.node(1),
        "riffdbd-test-abort-v1\tepoch-step-before",
        deadline,
    );
    let exit = voters.nodes[0]
        .take()
        .unwrap()
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    {
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(exit.status.signal(), Some(6), "the exit is the abort");
    }
    assert!(!abort.exists(), "the crash point fires once");
    std::fs::remove_file(&transfer).unwrap();
    voters.start(1, &seed);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    // The restarted seed leads again: its driver reads the membership it
    // formed instead of forming again from a single voter.
    expect_line(voters.node(1), &format!("{OBSERVED}\tformed\t3"), deadline);
    let after = released_on(&voters, 1, 0x7b, deadline).await;
    assert!(!after.replayed, "a new write after the restart");
    assert!(after.commit_sequence > before.commit_sequence);
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    let path = voters.fixture.database(name(1));
    let receipts = retained_receipts(&path);
    let steps = receipts
        .iter()
        .filter_map(|(sequence, _, step)| step.map(|(from, to)| (*sequence, from, to)))
        .collect::<Vec<_>>();
    // ADR-0408 decision 7: the restarted designee wrote its step before any
    // other receipt, so the receipt before the last step is not a lifecycle
    // receipt written at the old epoch after its vote moved. (The formation
    // step may follow the first start's activation, written before any vote.)
    let last = receipts
        .iter()
        .rposition(|(_, _, step)| step.is_some())
        .expect("a retained step");
    assert!(
        last > 0
            && !matches!(
                receipts[last - 1].1,
                riffdb_storage_api::ChangelogAttributionV3::DirtyActivation
                    | riffdb_storage_api::ChangelogAttributionV3::CleanClose
            ),
        "a lifecycle receipt at the old epoch precedes the restart's step: {receipts:?}"
    );
    let lineage = open_primary(&path)
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert_eq!(
        lineage.history_incarnation(),
        voters.lineage.history_incarnation(),
        "Continue keeps the incarnation"
    );
    assert!(
        steps.len() >= 2,
        "the formation step and one after the restart: {steps:?}"
    );
    for pair in steps.windows(2) {
        assert_eq!(pair[1].1, pair[0].2, "each step leaves the previous epoch");
        assert!(pair[1].2 > pair[0].2, "no to-epoch repeats: {steps:?}");
    }
    assert_eq!(
        steps.last().unwrap().2,
        lineage.leadership_epoch().get(),
        "the lineage is the last step's epoch"
    );
}

/// CPC-012: the registration of a current member is never retired. On a
/// formed cluster under local acknowledgement, an operator `RetireFollower`
/// of a registration no member's record carries retires it at exactly the
/// source's epoch, while the same retirement of either follower member's
/// registration is refused as `registration_conflict`, and both stay
/// registered.
// req: CPC-012
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_current_members_registration_is_never_retired() {
    use riffdb_storage_api::FollowerRegistrationPhaseV1;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(48, false).await;
    voters.form(&[], deadline).await;
    let mut client = voters.fixture.client(name(1)).await;
    let lineage = voters.lineage;
    let retire = |hold: [u8; 16], generation: u64, epoch: u64| v1::RetireFollowerRequest {
        request_id: fresh_request_id(),
        target: Some(v1::ReplicationFollowerTarget {
            database_id: lineage.database_id().as_bytes().to_vec(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: epoch,
            hold_id: hold.to_vec(),
        }),
        registration_generation: generation,
    };
    // The source's epoch is the one the non-member's retirement succeeds at.
    let base = lineage.leadership_epoch().get();
    let mut current = None;
    for epoch in base..base + 16 {
        match client
            .retire_follower(
                retire(NON_MEMBER_HOLD, voters.generations[2], epoch),
                &voters.admin,
            )
            .await
            .unwrap()
            .result
        {
            Some(v1::retire_follower_response::Result::Receipt(_)) => {
                current = Some(epoch);
                break;
            }
            Some(v1::retire_follower_response::Result::Refusal(refusal))
                if refusal == v1::FollowerAdministrationRefusal::LineageMismatch as i32 => {}
            other => panic!("retiring the non-member's registration at {epoch}: {other:?}"),
        }
    }
    let epoch = current.expect("a non-member's registration is retired at the source's epoch");
    for id in [2, 3] {
        let generation = voters.generations[usize::try_from(id - 2).unwrap()];
        assert_eq!(
            client
                .retire_follower(retire(hold(id), generation, epoch), &voters.admin)
                .await
                .unwrap()
                .result,
            Some(v1::retire_follower_response::Result::Refusal(
                v1::FollowerAdministrationRefusal::RegistrationConflict as i32
            )),
            "member {id}'s registration is never retired"
        );
    }
    drop(client);
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    let live = |hold: [u8; 16]| {
        use riffdb_storage_api::{
            AdministrationAuditReader as _, AdministrationAuditScan,
            AdministrationAuditScanRequest, StorageScanLimit, StoredAdministrationAuditRecordV1,
        };
        let ports = open_primary(&voters.fixture.database(name(1)));
        let AdministrationAuditScan::ExactEnd { records } = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                None,
                StorageScanLimit::new(500).unwrap(),
            ))
            .unwrap()
        else {
            panic!("bounded administration evidence must end");
        };
        records
            .into_iter()
            .filter_map(|record| match record.into_parts().0 {
                StoredAdministrationAuditRecordV1::Replication(value)
                    if *value.after().hold().id().as_bytes() == hold =>
                {
                    Some(value.after().phase())
                }
                _ => None,
            })
            .next_back()
    };
    for id in [2, 3] {
        assert_ne!(
            live(hold(id)),
            Some(FollowerRegistrationPhaseV1::Retired),
            "member {id} stays registered"
        );
        assert!(live(hold(id)).is_some());
    }
    assert_eq!(
        live(NON_MEMBER_HOLD),
        Some(FollowerRegistrationPhaseV1::Retired)
    );
}

/// A follower generation restart (`Fork` crossing / `BehindForkAnchor` rebuild)
/// that takes longer than 30 seconds (for example, a full structural validation
/// walk or multi-GB sibling rebuild) must complete without being aborted by a
/// hardcoded 30-second readiness timeout and livelocking in retries.
// req: CPC-007, CPC-011, REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_restart_rebuild_completes_past_thirty_seconds_without_timeout_abort() {
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut voters = Voters::prepare(47).await;
    let stream = voters.fixture.root().join("slow-rebuild-stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let bootstrap_hold = voters.fixture.root().join("slow-rebuild-bootstrap.hold");
    std::fs::write(&bootstrap_hold, b"transfer").unwrap();
    let bootstrap_hold_path = bootstrap_hold.to_str().unwrap().to_owned();
    voters
        .form_each(
            &[],
            [
                &[],
                &[
                    ("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str()),
                    ("RIFFDB_TEST_BOOTSTRAP_HOLD", bootstrap_hold_path.as_str()),
                ],
            ],
            deadline,
        )
        .await;

    // Hold node 3 behind node 2 before killing node 1 so node 2 is designated
    // via `Fork` and node 3 enters `restart_follower_generation` -> `start_online`
    // -> `rebuild_from_designee`.
    std::fs::write(&stream, b"").unwrap();
    let acknowledged = released_on(&voters, 1, 0x81, deadline).await;
    assert!(!acknowledged.replayed);
    let written = acknowledged.commit_sequence.expect("a committed write");
    super::fences::line_of(voters.node(3), "stream-held\t", deadline);
    assert!(super::fences::applied_on(&voters, 3).await < Some(written));
    voters.kill(1);

    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(designee, 2, "node 2 holds the quorum-acknowledged write");
    std::fs::remove_file(&stream).unwrap();

    // Wait until node 3's rebuild has persisted page 1 and paused inside
    // `start_online` -> `rebuild_from_designee`.
    expect_line(
        voters.node(3),
        &format!("{OBSERVED}\tbootstrap-held\ttransfer"),
        deadline,
    );

    // Keep the rebuild in flight for 32 seconds (past the legacy 30-second
    // `start_online` timeout) and assert no timeout failure occurs while it is
    // actively running.
    let hold_until = Instant::now() + Duration::from_secs(32);
    while Instant::now() < hold_until {
        match seen(voters.node(3), Duration::from_millis(250)) {
            Seen::Line(line) => {
                assert!(
                    !line.contains("follower-restart-failed")
                        && !line.contains("follower-restarted\tErr("),
                    "in-flight follower restart must not time out at 30s: {line}"
                );
            }
            Seen::Quiet => {}
            Seen::Exited => panic!("node 3 exited while rebuilding"),
        }
    }

    // Release the transfer hold: the SAME first restart attempt must finish
    // cleanly without any retry, and node 2 must release a fresh quorum write.
    std::fs::remove_file(&bootstrap_hold).unwrap();
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for node 3 follower restart completion"
        );
        match seen(voters.node(3), Duration::from_millis(250)) {
            Seen::Line(line) => {
                assert!(
                    !line.contains("follower-restart-failed")
                        && !line.contains("follower-restarted\tErr("),
                    "follower restart should succeed on attempt 0 without timeout retry: {line}"
                );
                if line == format!("{OBSERVED}\tfollower-restarted\tOk(())") {
                    break;
                }
            }
            Seen::Quiet => {}
            Seen::Exited => panic!("node 3 exited after releasing rebuild hold"),
        }
    }

    let fresh = released_on(&voters, 2, 0x82, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(3);
    voters.stop(2);
}

/// An in-flight follower restart (`start_online`) must run off the daemon
/// supervisor loop so `SIGTERM` shuts the daemon down promptly instead of
/// stalling until the restart or rebuild finishes.
// req: REP-003, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_restart_in_flight_does_not_block_graceful_shutdown() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(48).await;
    let stream = voters.fixture.root().join("shutdown-rebuild-stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let bootstrap_hold = voters
        .fixture
        .root()
        .join("shutdown-rebuild-bootstrap.hold");
    std::fs::write(&bootstrap_hold, b"transfer").unwrap();
    let bootstrap_hold_path = bootstrap_hold.to_str().unwrap().to_owned();
    voters
        .form_each(
            &[],
            [
                &[],
                &[
                    ("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str()),
                    ("RIFFDB_TEST_BOOTSTRAP_HOLD", bootstrap_hold_path.as_str()),
                ],
            ],
            deadline,
        )
        .await;

    std::fs::write(&stream, b"").unwrap();
    let acknowledged = released_on(&voters, 1, 0x83, deadline).await;
    assert!(!acknowledged.replayed);
    super::fences::line_of(voters.node(3), "stream-held\t", deadline);
    voters.kill(1);

    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(designee, 2);
    std::fs::remove_file(&stream).unwrap();

    expect_line(
        voters.node(3),
        &format!("{OBSERVED}\tbootstrap-held\ttransfer"),
        deadline,
    );

    // Send graceful shutdown while the rebuild is actively held: the daemon
    // must abort the background restart task and exit cleanly well within 8s.
    let mut node3 = voters.nodes[2].take().expect("node 3 running");
    let shutdown_started = Instant::now();
    let exit = node3
        .shutdown_cleanly(b"shutdown\n", Duration::from_secs(8))
        .expect("daemon must shut down promptly while follower restart is in flight");
    assert!(
        exit.status.success(),
        "expected clean shutdown exit, got {exit:?} after {:?}",
        shutdown_started.elapsed()
    );
    let _ = std::fs::remove_file(&bootstrap_hold);
    voters.stop(2);
}
