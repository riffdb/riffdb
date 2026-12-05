#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0418 decisions 4 to 6: a process kill at every
//! step of a journaled outbox or event-consumer transition (after staging,
//! after the lane append, after the group sync, after the return, during
//! the checkpoint commit and after it) applies each acknowledged
//! transition exactly once. Two recoveries agree with each other, create
//! no commit, event or receipt, keep every transition whole, and the sink
//! never receives an event whose claim was not durable; pending events are
//! then delivered. A combined frame of one page's successes and the next
//! page's claims (ADR-0418 Amendment 2) is killed before and after its
//! group sync: the next page is never delivered before that frame returns.
// req: CON-004, CON-006, REC-001, REC-002, EFF-002
#[allow(dead_code, reason = "each ADR-0418 daemon test uses part of it")]
#[path = "../outbox/journaled_support.rs"]
mod journaled_support;
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use journaled_support::*;
use riffdb_catalog::validate_catalog_history;
use riffdb_client_rust::{CallMetadata, RiffDbClient};
use riffdb_proto::v1;
use riffdb_storage_api::{
    EventConsumerRepository, EvidencePageLimit, OutboxDeliveryStateV1, OutboxRepository,
    OutboxStatusReadResultV1, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StructuralEvidenceCursor,
    StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
};
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_types::{CommitSequence, DigestKeyId, EventId, Timestamp};
use support::*;

/// Arms one journaled-transition kill point as `<transition>:<step>`.
const KILL_POINT: &str = "RIFFDB_TEST_JOURNALED_TRANSITION_KILL";
/// The steps ADR-0418's Checks name, in the order a transition reaches them.
const STEPS: [&str; 6] = [
    "after_staging",
    "after_lane_append",
    "after_group_sync",
    "after_return",
    "during_checkpoint_commit",
    "after_checkpoint_commit",
];
/// The steps around a combined frame's group sync (ADR-0418 Amendment 2
/// decision 6): before it, and after it but before the frame returns.
const COMBINED_STEPS: [&str; 2] = ["after_lane_append", "after_group_sync"];
/// The outbox page and claim and success group bound (Amendment 2).
const PAGE: usize = 64;
/// A backlog of two full pages and a partial one, so the worker commits a
/// combined frame after delivering the first page.
const COMBINED_BACKLOG: usize = 2 * PAGE + 2;
/// How long one armed process may run before its kill point counts as
/// never reached.
const KILL_DEADLINE: Duration = Duration::from_secs(90);
/// A scheduled checkpoint after this many transitions, so the checkpoint
/// steps are reached promptly.
const CHECKPOINT_TRANSITIONS: &str = "1";
/// A webhook to a closed loopback port: every attempt fails.
fn failing_webhook(max_attempts: u32) -> String {
    format!(
        "[maintenance.outbox]\nkind = \"http_webhook\"\nendpoint = \"http://127.0.0.1:1/hook\"\n\
         max_attempts = {max_attempts}\n"
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Transition {
    Claim,
    Success,
    SuccessAndClaim,
    Retry,
    DeadLetter,
    Lease,
    Acknowledge,
    Seek,
}

impl Transition {
    const ALL: [Self; 8] = [
        Self::Claim,
        Self::Success,
        Self::SuccessAndClaim,
        Self::Retry,
        Self::DeadLetter,
        Self::Lease,
        Self::Acknowledge,
        Self::Seek,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Success => "success",
            Self::SuccessAndClaim => "success_and_claim",
            Self::Retry => "retry",
            Self::DeadLetter => "dead_letter",
            Self::Lease => "lease",
            Self::Acknowledge => "acknowledge",
            Self::Seek => "seek",
        }
    }

    const fn is_outbox(self) -> bool {
        matches!(
            self,
            Self::Claim | Self::Success | Self::SuccessAndClaim | Self::Retry | Self::DeadLetter
        )
    }

    /// The kill steps this case takes.
    const fn steps(self) -> &'static [&'static str] {
        match self {
            Self::SuccessAndClaim => &COMBINED_STEPS,
            _ => &STEPS,
        }
    }

    /// Whether events reach the durable local archive under this case's
    /// configuration (the retry and dead-letter cases fail every attempt).
    const fn delivers(self) -> bool {
        !matches!(self, Self::Retry | Self::DeadLetter)
    }

    fn database(self) -> TestResult<Database> {
        let label = format!("journaled-crash-{}", self.name());
        match self {
            // Two attempts, so an event's only retry is its first failure:
            // its second ends in a dead letter. An earlier event whose
            // backoff elapses during a step therefore never reaches the
            // armed retry, which is always a new event's first failure.
            Self::Retry => {
                Database::configured_with(&label, Profile::Standard, false, &failing_webhook(2))
            }
            Self::DeadLetter => {
                Database::configured_with(&label, Profile::Standard, false, &failing_webhook(1))
            }
            _ => Database::with_outbox(&label, Profile::Standard),
        }
    }
}

/// What a recovered store holds: the commit and receipt tails, every
/// allocation event's delivery status, and the consumer inventory.
#[derive(Debug, Eq, PartialEq)]
struct Recovered {
    tail: String,
    statuses: Vec<(u64, String)>,
    consumers: String,
}

fn digest_key(id: u32) -> TestResult<ReadableDigestKey> {
    Ok(ReadableDigestKey::v1(
        DigestKeyId::new(id).ok_or_else(|| failure("digest key id"))?,
    ))
}

/// Opens the stopped store, recovering its journal, through full startup
/// validation, as the daemon does.
fn open_operational(database: &Database) -> TestResult<RedbOperationalPorts> {
    let inputs = StartupValidationInputs::new(
        Timestamp::new(
            i64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs(),
            )?,
            0,
        )?,
        ReadableCapabilityDigestInventory::new(vec![digest_key(7)?])?,
        ReadableIdempotencyDigestInventory::new(vec![digest_key(9)?])?,
    );
    let mut session = RedbStore::open(&database.database)?.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(
            cursor,
            EvidencePageLimit::new(64).ok_or_else(|| failure("page limit"))?,
        )? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err(failure(format!("structural findings: {findings:?}")));
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, history_end) = validate_catalog_history(&mut session)?.into_parts();
    Ok(session
        .finish(end, history_end)?
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?)
}

fn recovered(database: &Database, allocated: &[u64]) -> TestResult<Recovered> {
    let ports = open_operational(database)?;
    let tail = format!(
        "{:?}",
        ports
            .published_changelog_snapshot_v3()?
            .authoritative_state_v3()?
            .history()
            .tail()
    );
    let mut statuses = Vec::new();
    for sequence in allocated {
        let event_id = EventId::new(
            CommitSequence::new(*sequence).ok_or_else(|| failure("sequence"))?,
            0,
        );
        let status = match ports.read_outbox_status(event_id)? {
            OutboxStatusReadResultV1::Status(status) => format!("{status:?}"),
            OutboxStatusReadResultV1::AuthoritativeIntentMissing => {
                return Err(failure(format!("event {sequence} lost its intent")));
            }
        };
        statuses.push((*sequence, status));
    }
    let consumers = format!("{:?}", ports.inspect_event_consumer_inventory()?);
    drop(ports);
    Ok(Recovered {
        tail,
        statuses,
        consumers,
    })
}

/// The delivery state an outbox case's transition writes, by debug name.
fn outbox_state_written(transition: Transition, status: &str) -> bool {
    match transition {
        Transition::Claim => status.contains("Delivering"),
        Transition::Success | Transition::SuccessAndClaim => status.contains("Delivered"),
        // A retry is checked against the store before the kill, in
        // `new_first_retries`.
        Transition::Retry => false,
        Transition::DeadLetter => status.contains("DeadLetter"),
        Transition::Lease | Transition::Acknowledge | Transition::Seek => false,
    }
}

/// Whether the status is a first failure's retry: pending after one attempt.
fn first_retry(status: &str) -> bool {
    status.contains("Pending") && status.contains("attempts: 1,")
}

/// The events whose first retry `after` holds and `before` did not. Under
/// the retry case's two-attempt policy every retry transition is an event's
/// first failure, so this is exactly the set of retries applied in between.
fn new_first_retries(before: &Recovered, after: &Recovered) -> Vec<u64> {
    after
        .statuses
        .iter()
        .filter(|(sequence, status)| {
            first_retry(status)
                && !before
                    .statuses
                    .iter()
                    .any(|(earlier, prior)| earlier == sequence && first_retry(prior))
        })
        .map(|(sequence, _)| *sequence)
        .collect()
}

/// One database per transition kind, killed once at every step.
struct Case {
    transition: Transition,
    database: Database,
    module_hash: Vec<u8>,
    consumer: CallMetadata,
    /// Every allocation's commit sequence, in order.
    allocated: Vec<u64>,
    /// The allocations committed by a dying daemon and adopted after it,
    /// whose ordinal the next step retries.
    adopted: Vec<u64>,
    /// The budget's commit, the last commit before any allocation.
    budget: u64,
    next_ordinal: u64,
}

/// The daemon's listen address, or why it never became ready.
fn started(daemon: &Daemon) -> TestResult<SocketAddr> {
    daemon.address().map_err(|error| {
        let stderr = daemon
            .stderr
            .lock()
            .map(|lines| lines.join("\n"))
            .unwrap_or_default();
        failure(format!("the daemon did not start: {error}\n{stderr}"))
    })
}

impl Case {
    async fn prepare(transition: Transition) -> TestResult<Self> {
        let mut database = transition.database()?;
        let daemon = database.spawn(None)?;
        let address = started(&daemon)?;
        database
            .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
            .await?;
        let metadata = database.authenticated()?;
        let mut client = connect(address).await?;
        let budget = execute_raw(&mut client, &budget_for(0), &metadata)
            .await?
            .commit_sequence;
        let (module_hash, consumer) = consumer_metadata(&database, address).await?;
        daemon.shutdown()?;
        Ok(Self {
            transition,
            database,
            module_hash,
            consumer,
            allocated: Vec::new(),
            adopted: Vec::new(),
            budget,
            next_ordinal: 0,
        })
    }

    async fn allocate(&mut self, address: SocketAddr) -> TestResult<u64> {
        let metadata = self.database.authenticated()?;
        let mut client = connect(address).await?;
        let response = execute_raw(
            &mut client,
            &allocation_for(0, self.next_ordinal),
            &metadata,
        )
        .await?;
        self.next_ordinal += 1;
        // A retried ordinal whose first attempt committed under the dying
        // daemon replays its idempotent outcome: the commit
        // `adopt_unacknowledged` already recorded, never a second event.
        if self.adopted.contains(&response.commit_sequence) {
            return Ok(response.commit_sequence);
        }
        if self.allocated.contains(&response.commit_sequence) {
            return Err(failure(format!(
                "allocation {} returned the recorded commit {}",
                self.next_ordinal - 1,
                response.commit_sequence
            )));
        }
        self.allocated.push(response.commit_sequence);
        Ok(response.commit_sequence)
    }

    fn pull(&self) -> TestResult<v1::ConsumeEventStreamRequest> {
        Ok(v1::ConsumeEventStreamRequest {
            request_id: request_id()?,
            selection: Some(consumer_selection(&self.module_hash, 0)),
            batch_limit: 1,
            in_flight_limit: 1,
            // Short, so a lease a killed daemon left durable expires (the minimum lease) and the
            // next case step can lease again.
            lease_seconds: 5,
            maximum_wait_nanos: 0,
            progress_cursor: Vec::new(),
        })
    }

    /// Adopts each allocation the dying daemon committed but never
    /// acknowledged: only allocations commit while a case is driven, so they
    /// are the commits after the last acknowledged one, or after the budget
    /// when the kill came before the first allocation's response.
    fn adopt_unacknowledged(&mut self) -> TestResult<()> {
        let ports = open_operational(&self.database)?;
        let mut next = self.allocated.last().copied().unwrap_or(self.budget) + 1;
        loop {
            let event_id = EventId::new(
                CommitSequence::new(next).ok_or_else(|| failure("sequence"))?,
                0,
            );
            match ports.read_outbox_status(event_id)? {
                OutboxStatusReadResultV1::Status(_) => {
                    self.allocated.push(next);
                    self.adopted.push(next);
                    next += 1;
                }
                OutboxStatusReadResultV1::AuthoritativeIntentMissing => return Ok(()),
            }
        }
    }

    /// Drives this case's transition until the armed daemon dies. Errors
    /// from the dying daemon are expected and ignored.
    async fn drive(&mut self, daemon: &mut Daemon) -> TestResult<()> {
        let address = match started(daemon) {
            Ok(address) => address,
            // The armed daemon can reach its kill point during start-up, as
            // when its worker retries an event the previous case left due;
            // the caller then checks the exit and the kill marker.
            Err(error) => {
                return match daemon.wait_for_exit(PROCESS_KILL_TIMEOUT) {
                    Ok(_) => Ok(()),
                    Err(_) => Err(error),
                };
            }
        };
        let started = Instant::now();
        let mut last = Ok(());
        while !daemon.exited() {
            if started.elapsed() > KILL_DEADLINE {
                return Err(failure(format!(
                    "{} never reached its kill point after {} allocations (last step: {last:?}): {}",
                    self.transition.name(),
                    self.allocated.len(),
                    daemon.tail()
                )));
            }
            last = self.step(address).await.map_err(|error| error.to_string());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// Pulls, then acknowledges what was leased.
    async fn pull_and_acknowledge(&self, client: &mut RiffDbClient) -> TestResult<()> {
        let pulled = rpc(
            "consumer pull",
            client.consume_event_stream(self.pull()?, &self.consumer),
        )
        .await?;
        for consumed in pulled.events {
            let event = consumed.event.ok_or_else(|| failure("event body"))?;
            rpc(
                "consumer acknowledgement",
                client.acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: request_id()?,
                        selection: Some(consumer_selection(&self.module_hash, 0)),
                        history_incarnation: event.history_incarnation,
                        leases: vec![v1::EventLeaseEvidence {
                            event_id: event.event_id,
                            lease_token: consumed.lease_token,
                        }],
                    },
                    &self.consumer,
                ),
            )
            .await?;
        }
        Ok(())
    }

    /// Allocates `count` events with no outbox configured, so the next
    /// daemon's worker meets them as a backlog of full pages.
    async fn fill_backlog(&mut self, count: usize) -> TestResult<Vec<u64>> {
        self.database.outbox = false;
        self.database.write_configuration()?;
        let daemon = self.database.spawn(None)?;
        let address = started(&daemon)?;
        let mut batch = Vec::with_capacity(count);
        for _ in 0..count {
            batch.push(self.allocate(address).await?);
        }
        daemon.shutdown()?;
        self.database.outbox = true;
        self.database.write_configuration()?;
        Ok(batch)
    }

    async fn step(&mut self, address: SocketAddr) -> TestResult<()> {
        if self.transition == Transition::SuccessAndClaim {
            // The worker drains the backlog on its own.
            return Ok(());
        }
        if self.transition.is_outbox() {
            // Each allocation's event is claimed, then delivered (or
            // failed) and completed by the daemon's own worker.
            self.allocate(address).await?;
            return Ok(());
        }
        let mut client = connect(address).await?;
        if self.allocated.len() < 2 {
            self.allocate(address).await?;
        }
        match self.transition {
            Transition::Lease => {
                rpc(
                    "consumer pull",
                    client.consume_event_stream(self.pull()?, &self.consumer),
                )
                .await?;
                // A further allocation leaves the next pull an event.
                self.allocate(address).await?;
            }
            Transition::Acknowledge => {
                self.pull_and_acknowledge(&mut client).await?;
                self.allocate(address).await?;
            }
            Transition::Seek => {
                // Advance past what is leased, then rewind to the start, so
                // every seek changes the checkpoint.
                self.pull_and_acknowledge(&mut client).await?;
                rpc(
                    "consumer seek",
                    client.seek_event_stream_consumer(
                        v1::SeekEventStreamConsumerRequest {
                            request_id: request_id()?,
                            selection: Some(consumer_selection(&self.module_hash, 0)),
                            checkpoint: Some(v1::EventConsumerCheckpoint {
                                position: Some(
                                    v1::event_consumer_checkpoint::Position::BeforeFirst(
                                        v1::Unit {},
                                    ),
                                ),
                            }),
                            progress_cursor: Vec::new(),
                        },
                        &self.consumer,
                    ),
                )
                .await?;
                self.allocate(address).await?;
            }
            Transition::Claim
            | Transition::Success
            | Transition::SuccessAndClaim
            | Transition::Retry
            | Transition::DeadLetter => {}
        }
        Ok(())
    }

    /// Kills at `step`, recovers twice, and checks the transition is whole
    /// and recovery created nothing; then delivers what is pending.
    async fn kill_and_recover(&mut self, step: &str) -> TestResult<()> {
        let point = format!("{}:{step}", self.transition.name());
        let batch = if self.transition == Transition::SuccessAndClaim {
            self.fill_backlog(COMBINED_BACKLOG).await?
        } else {
            Vec::new()
        };
        let marker = self.database.kill_marker();
        let _ = std::fs::remove_file(&marker);
        // The store before the kill, read while no daemon holds it.
        let before = if self.transition == Transition::Retry {
            let before = recovered(&self.database, &self.allocated)
                .map_err(|error| failure(format!("before the kill: {error:?}")))?;
            // Nothing is mid-delivery, so the armed daemon's start-up
            // recovery normalizes no claim through a retry.
            if before
                .statuses
                .iter()
                .any(|(_, status)| status.contains("Delivering"))
            {
                return Err(failure(format!(
                    "{point}: a claim is in flight before the kill: {before:?}"
                )));
            }
            Some(before)
        } else {
            None
        };
        // The archive is observed while no daemon holds it.
        let archived_before = if self.transition.delivers() {
            self.database.archived_events().unwrap_or(0)
        } else {
            0
        };
        let mut daemon = Daemon::spawn(
            &self.database,
            &[
                (KILL_POINT, point.as_str()),
                (
                    KILL_MARKER,
                    marker.to_str().ok_or_else(|| failure("marker"))?,
                ),
                (SCHEDULED_CHECKPOINT_TRANSITIONS, CHECKPOINT_TRANSITIONS),
            ],
        )?;
        self.drive(&mut daemon).await?;
        let status = daemon.wait_for_exit(PROCESS_KILL_TIMEOUT)?;
        let reached = std::fs::read_to_string(&marker).unwrap_or_default();
        if status.success() || reached.trim() != point {
            return Err(failure(format!(
                "the daemon exited {status} at {reached:?}, not at {point}"
            )));
        }
        drop(daemon);
        self.adopt_unacknowledged()
            .map_err(|error| failure(format!("adoption after the kill: {error:?}")))?;

        // The sink never receives an event whose claim was not yet durable
        // and returned: a kill before the claim's return delivers nothing.
        if self.transition == Transition::Claim
            && matches!(
                step,
                "after_staging" | "after_lane_append" | "after_group_sync"
            )
        {
            let archived = self.database.archived_events()?;
            if archived != archived_before {
                return Err(failure(format!(
                    "{point}: the sink received an event before its claim returned"
                )));
            }
        }

        // Two recoveries agree: recovery is idempotent and creates no
        // commit, event, outcome or receipt.
        let first = recovered(&self.database, &self.allocated)
            .map_err(|error| failure(format!("first recovery: {error:?}")))?;
        let second = recovered(&self.database, &self.allocated)
            .map_err(|error| failure(format!("second recovery: {error:?}")))?;
        if first != second {
            return Err(failure(format!(
                "{point}: the second recovery differs from the first:\n{first:?}\n{second:?}"
            )));
        }
        let durable = !matches!(step, "after_staging" | "after_lane_append");
        if self.transition == Transition::SuccessAndClaim {
            self.check_combined(&point, durable, &batch, &first, archived_before)?;
        }
        if step == "after_staging" {
            // Nothing staged reaches the store.
            if self.transition.is_outbox()
                && first
                    .statuses
                    .last()
                    .is_some_and(|(_, status)| outbox_state_written(self.transition, status))
                && self.transition == Transition::Claim
            {
                return Err(failure(format!("{point}: a staged claim became durable")));
            }
            // Every retry reaches the armed point, so the first one dies
            // staged and no retry is durable.
            if let Some(before) = &before
                && !new_first_retries(before, &first).is_empty()
            {
                return Err(failure(format!("{point}: a staged retry became durable")));
            }
        }
        if durable && self.transition.is_outbox() {
            let written = first
                .statuses
                .iter()
                .any(|(_, status)| outbox_state_written(self.transition, status))
                || (self.transition == Transition::Claim
                    && first.statuses.iter().any(|(_, s)| s.contains("Delivered")))
                || before.as_ref().is_some_and(|before| {
                    let applied = new_first_retries(before, &first).len();
                    // A kill at a frame's own step follows exactly the one
                    // armed retry; a checkpoint step fires only when a
                    // checkpoint covering it commits, after later retries.
                    if matches!(step, "after_group_sync" | "after_return") {
                        applied == 1
                    } else {
                        applied >= 1
                    }
                });
            if !written {
                return Err(failure(format!(
                    "{point}: the durable transition is absent after recovery: {first:?} \
                     (before the kill: {before:?})"
                )));
            }
        }

        // Pending events are then delivered, each exactly once.
        let daemon = self.database.spawn(None)?;
        let address = started(&daemon)?;
        if self.transition.delivers() {
            self.database.wait_for_outbox_idle(address).await?;
        }
        daemon.shutdown()?;
        if self.transition.delivers() {
            let archived = self.database.archived_events()?;
            if archived != u64::try_from(self.allocated.len())? {
                return Err(failure(format!(
                    "{point}: {archived} archived events for {} allocations",
                    self.allocated.len()
                )));
            }
        }
        let settled = recovered(&self.database, &self.allocated)?;
        for (sequence, status) in &settled.statuses {
            let delivered = status.contains("Delivered");
            let failed = status.contains("DeadLetter") || status.contains("Pending");
            if self.transition.delivers() && !delivered
                || !self.transition.delivers() && !(failed || status.contains("Delivering"))
            {
                return Err(failure(format!(
                    "{point}: event {sequence} settled as {status}"
                )));
            }
        }
        let _ = OutboxDeliveryStateV1::is_pending;
        Ok(())
    }

    /// A combined frame killed before its group sync leaves the first page
    /// delivered and Delivering, and the next page never claimed, unless the
    /// kill came after the frame's lane append and its written bytes
    /// survived, which applies it whole; after the sync,
    /// the first page is Delivered and the next page Delivering. Either way
    /// the sink holds no event of the next page, whose delivery waits for
    /// the frame's return.
    fn check_combined(
        &self,
        point: &str,
        durable: bool,
        batch: &[u64],
        recovered: &Recovered,
        archived_before: u64,
    ) -> TestResult<()> {
        let count = |state: &str| {
            recovered
                .statuses
                .iter()
                .filter(|(sequence, status)| batch.contains(sequence) && status.contains(state))
                .count()
        };
        let (delivered, delivering) = (count("Delivered"), count("Delivering"));
        let absent = count("AbsentInitialPending");
        // The backlog fills two pages before the worker dispatches, so its
        // first page is full: a combined frame that survived delivered all of
        // it and claimed the next full page; one lost at the kill leaves the
        // first page claimed alone. A frame appended but not yet synced may
        // survive a process kill, whose written bytes the kernel keeps, so
        // either whole outcome is valid there and nothing in between.
        let applied = delivered == PAGE && delivering == PAGE && absent == batch.len() - 2 * PAGE;
        let lost = delivered == 0 && delivering == PAGE && absent == batch.len() - PAGE;
        let expected = if durable {
            applied
        } else if point.ends_with(":after_lane_append") {
            applied || lost
        } else {
            lost
        };
        if !expected {
            return Err(failure(format!(
                "{point}: {delivered} Delivered, {delivering} Delivering, {absent} absent of {}",
                batch.len()
            )));
        }
        let archived = self.database.archived_events()?;
        if archived.saturating_sub(archived_before) > u64::try_from(PAGE)? {
            return Err(failure(format!(
                "{point}: the sink received {} events, past the first page, before the \
                 combined frame returned",
                archived - archived_before
            )));
        }
        Ok(())
    }
}

// req: CON-004, CON-006, REC-001, REC-002, EFF-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journaled_transition_crash_at_each_step_applies_exactly_once() -> TestResult<()> {
    for transition in Transition::ALL {
        let mut case = Case::prepare(transition)
            .await
            .map_err(|error| failure(format!("{}: prepare: {error}", transition.name())))?;
        for step in transition.steps() {
            case.kill_and_recover(step)
                .await
                .map_err(|error| failure(format!("{}:{step}: {error}", transition.name())))?;
        }
    }
    Ok(())
}
