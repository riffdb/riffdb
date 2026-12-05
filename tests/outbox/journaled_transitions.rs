#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0418 decisions 1 to 5 and 9: under production
//! durability, outbox status transitions and event-consumer transitions
//! commit as journal frames beside ordered writes. Delivery keeps up with
//! the ordered-write rate, nothing drains the journal suffix, waits for a
//! checkpoint or commits directly for either attribution, and the journal
//! rotates only when an extent is full.
// req: EFF-002, CON-002, CON-003, CON-004, REC-001
#[path = "journaled_support.rs"]
mod journaled_support;
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "../storage_recovery/journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use journaled_support::*;
use riffdb_client_rust::CallMetadata;
use riffdb_proto::v1;
use support::*;

/// Ordered writers: ADR-0418's Checks name the C3D 32-client rate, or this
/// host's maximum if lower; the writers run unpaced, at this host's maximum.
const CLIENTS: u64 = 32;
/// ADR-0418's Checks: the load runs for at least 60 seconds.
const LOAD: Duration = Duration::from_secs(60);
/// Commit-to-sink lag bounds during the load, and the backlog bound after.
const MAX_P99_LAG: Duration = Duration::from_secs(1);
const MAX_LAG: Duration = Duration::from_secs(2);
const BACKLOG_EMPTIES_WITHIN: Duration = Duration::from_secs(5);
/// The consumer's pull bounds.
const CONSUMER_BATCH: u32 = 64;
const CONSUMER_DRAIN_DEADLINE: Duration = Duration::from_secs(60);
/// Each client reconnects this often, as a long-running application would.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(60);
/// The largest webhook request the memory sink reads.
const MAX_SINK_REQUEST_BYTES: usize = 1 << 20;
/// The webhook connector keeps its connection alive: at most one connection
/// per this many deliveries (the run's first connection is one).
const DELIVERIES_PER_CONNECTION: u64 = 100;
/// One acknowledged allocation: its client, ordinal, commit sequence, and
/// when its request was sent (an upper bound on its commit's start).
#[derive(Clone, Copy)]
struct Allocated {
    client: u64,
    ordinal: u64,
    commit_sequence: u64,
    sent: Instant,
}

/// One webhook delivery the memory sink accepted.
struct Received {
    commit_sequence: u64,
    payload_canonical_hex: String,
    at: Instant,
}

/// What the memory sink saw: its deliveries, the connections they came on,
/// and the time it spent serving them.
struct SinkRecord {
    received: Vec<Received>,
    connections: u64,
    service: Duration,
}

/// An in-memory webhook sink on a loopback port. It runs on its own runtime,
/// apart from the test's clients, keeps each delivery in memory and answers
/// `204` as soon as a request is read, so it accepts events at least as fast
/// as the daemon produces them and is never the bottleneck (ADR-0418's
/// Checks bound the lag "with the sink not slow"). It serves every request a
/// connection carries, so it also counts connections per delivered event.
struct MemorySink {
    address: SocketAddr,
    record: Arc<Mutex<SinkRecord>>,
    faults: Arc<Mutex<Vec<String>>>,
    /// Taken at drop and shut down in the background, since the test drops
    /// the sink inside its own runtime.
    runtime: Option<tokio::runtime::Runtime>,
}

impl Drop for MemorySink {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl MemorySink {
    fn start() -> TestResult<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("memory-sink")
            .enable_all()
            .build()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let record = Arc::new(Mutex::new(SinkRecord {
            received: Vec::new(),
            connections: 0,
            service: Duration::ZERO,
        }));
        let faults = Arc::new(Mutex::new(Vec::new()));
        {
            let record = Arc::clone(&record);
            let faults = Arc::clone(&faults);
            runtime.spawn(async move {
                let Ok(listener) = tokio::net::TcpListener::from_std(listener) else {
                    if let Ok(mut faults) = faults.lock() {
                        faults.push("the sink could not listen".to_owned());
                    }
                    return;
                };
                loop {
                    let Ok((socket, _)) = listener.accept().await else {
                        continue;
                    };
                    let record = Arc::clone(&record);
                    let faults = Arc::clone(&faults);
                    tokio::spawn(async move {
                        if let Err(error) = Self::serve(socket, &record).await
                            && let Ok(mut faults) = faults.lock()
                        {
                            faults.push(error.to_string());
                        }
                    });
                }
            });
        }
        Ok(Self {
            address,
            record,
            faults,
            runtime: Some(runtime),
        })
    }

    /// Serves every webhook request one connection carries, recording each
    /// and acknowledging it, until the client closes the connection or asks
    /// for it to close.
    async fn serve(
        mut socket: tokio::net::TcpStream,
        record: &Mutex<SinkRecord>,
    ) -> TestResult<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        record.lock().map_err(|_| failure("sink lock"))?.connections += 1;
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 16 * 1024];
        loop {
            let (head_end, length, close) = loop {
                if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    let head = std::str::from_utf8(&buffer[..end])?;
                    let header = |wanted: &str| {
                        head.lines().find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case(wanted)
                                .then(|| value.trim().to_owned())
                        })
                    };
                    let length = header("content-length")
                        .and_then(|value| value.parse::<usize>().ok())
                        .ok_or_else(|| failure("a webhook request has no content length"))?;
                    let close = header("connection")
                        .is_some_and(|value| value.eq_ignore_ascii_case("close"));
                    break (end + 4, length, close);
                }
                if buffer.len() > MAX_SINK_REQUEST_BYTES {
                    return Err(failure("a webhook request exceeded the sink's bound"));
                }
                let read = socket.read(&mut chunk).await?;
                if read == 0 {
                    return if buffer.is_empty() {
                        Ok(())
                    } else {
                        Err(failure("a webhook request ended before its head"))
                    };
                }
                buffer.extend_from_slice(&chunk[..read]);
            };
            let started = Instant::now();
            if head_end + length > MAX_SINK_REQUEST_BYTES {
                return Err(failure("a webhook body exceeded the sink's bound"));
            }
            while buffer.len() < head_end + length {
                let read = socket.read(&mut chunk).await?;
                if read == 0 {
                    return Err(failure("a webhook request ended before its body"));
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            let at = Instant::now();
            let body: serde_json::Value =
                serde_json::from_slice(&buffer[head_end..head_end + length])?;
            buffer.drain(..head_end + length);
            let commit_sequence = body["commit_sequence"]
                .as_u64()
                .ok_or_else(|| failure("a webhook body has no commit sequence"))?;
            let payload_canonical_hex = body["payload_canonical_hex"]
                .as_str()
                .ok_or_else(|| failure("a webhook body has no canonical payload"))?
                .to_owned();
            let response: &[u8] = if close {
                b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            } else {
                b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"
            };
            socket.write_all(response).await?;
            {
                let mut record = record.lock().map_err(|_| failure("sink lock"))?;
                record.received.push(Received {
                    commit_sequence,
                    payload_canonical_hex,
                    at,
                });
                record.service += started.elapsed();
            }
            if close {
                socket.shutdown().await?;
                return Ok(());
            }
        }
    }

    /// The daemon's outbox section delivering to this sink.
    fn configuration(&self) -> String {
        format!(
            "[maintenance.outbox]\nkind = \"http_webhook\"\nendpoint = \"http://{}/events\"\n",
            self.address
        )
    }

    /// Stops the sink and returns what it saw, failing on any malformed
    /// request.
    fn finish(mut self) -> TestResult<SinkRecord> {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
        let faults = std::mem::take(&mut *self.faults.lock().map_err(|_| failure("sink lock"))?);
        if let Some(fault) = faults.first() {
            return Err(failure(format!(
                "the memory sink refused {} requests, first: {fault}",
                faults.len()
            )));
        }
        let mut record = self.record.lock().map_err(|_| failure("sink lock"))?;
        Ok(SinkRecord {
            received: std::mem::take(&mut record.received),
            connections: record.connections,
            service: record.service,
        })
    }
}

/// `CLIENTS` clients allocate unpaced from ordinal 0 until `stop` is set.
async fn allocate_until_stopped(
    address: SocketAddr,
    metadata: CallMetadata,
    stop: Arc<AtomicBool>,
) -> TestResult<Vec<Allocated>> {
    let mut tasks = Vec::new();
    for client_index in 0..CLIENTS {
        let metadata = metadata.clone();
        let stop = Arc::clone(&stop);
        let mut client = connect(address).await?;
        tasks.push(tokio::spawn(async move {
            let mut allocated = Vec::new();
            let mut connected = Instant::now();
            let mut ordinal = 0;
            while !stop.load(Ordering::Acquire) {
                if connected.elapsed() > CONNECTION_LIFETIME {
                    client = connect(address).await?;
                    connected = Instant::now();
                }
                let sent = Instant::now();
                let response = execute_raw(
                    &mut client,
                    &allocation_for(client_index, ordinal),
                    &metadata,
                )
                .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "allocation {client_index}/{ordinal} completed as {}",
                        response.status
                    )));
                }
                allocated.push(Allocated {
                    client: client_index,
                    ordinal,
                    commit_sequence: response.commit_sequence,
                    sent,
                });
                ordinal += 1;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(allocated)
        }));
    }
    let mut allocated = Vec::new();
    for task in tasks {
        allocated.extend(task.await??);
    }
    Ok(allocated)
}

/// Every allocation's event reached the sink exactly once with its own
/// matter and the sink received nothing else. Returns each event's lag from
/// its command's send (no later than its commit) to the sink's acceptance,
/// sorted.
fn delivered_exactly_once(
    allocated: &[Allocated],
    received: &[Received],
) -> TestResult<Vec<Duration>> {
    let mut by_sequence = std::collections::BTreeMap::new();
    for delivery in received {
        if by_sequence
            .insert(delivery.commit_sequence, delivery)
            .is_some()
        {
            return Err(failure(format!(
                "the event at sequence {} reached the sink twice",
                delivery.commit_sequence
            )));
        }
    }
    if by_sequence.len() != allocated.len() {
        return Err(failure(format!(
            "the sink received {} events for {} allocations",
            by_sequence.len(),
            allocated.len()
        )));
    }
    let mut lags = Vec::with_capacity(allocated.len());
    for entry in allocated {
        let delivery = by_sequence.get(&entry.commit_sequence).ok_or_else(|| {
            failure(format!(
                "allocation {}/{} at sequence {} was never delivered",
                entry.client, entry.ordinal, entry.commit_sequence
            ))
        })?;
        let matter_hex = matter(entry.client, entry.ordinal)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let carries = delivery
            .payload_canonical_hex
            .match_indices(&matter_hex)
            .any(|(at, _)| at % 2 == 0);
        if !carries {
            return Err(failure(format!(
                "the event at sequence {} does not carry its matter",
                entry.commit_sequence
            )));
        }
        lags.push(delivery.at.saturating_duration_since(entry.sent));
    }
    lags.sort_unstable();
    Ok(lags)
}

fn percentile(sorted: &[Duration], fraction: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = ((sorted.len() as f64 * fraction).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

/// Pulls and acknowledges the consumer's partition until `stop` is set and
/// the consumer has acknowledged `expected` (read once `stop` is set).
/// Returns the event ids acknowledged, in order.
async fn consume(
    address: SocketAddr,
    module_hash: Vec<u8>,
    metadata: CallMetadata,
    stop: Arc<AtomicBool>,
    expected: Arc<AtomicU64>,
) -> TestResult<(Vec<u64>, Option<String>)> {
    let mut client = connect(address).await?;
    let mut acknowledged = Vec::new();
    let mut progress_cursor = Vec::new();
    let mut stopped_at = None;
    let mut at_stop = 0;
    // Pulls after the load stops, by disposition, and the last status seen.
    let mut dispositions = [0_u64; 4];
    let mut empty_pulls = 0_u64;
    let mut last_status = None;
    // Acknowledgement round trips, reported when the consumer finishes.
    let mut ack_latencies = Vec::new();
    let report = |latencies: &mut Vec<Duration>, acknowledged: usize| {
        latencies.sort_unstable();
        eprintln!(
            "journaled-transitions: consumer acknowledged {acknowledged}; acknowledgement p50 \
             {:?} p99 {:?} max {:?}",
            percentile(latencies, 0.50),
            percentile(latencies, 0.99),
            latencies.last().copied().unwrap_or_default()
        );
    };
    loop {
        if stop.load(Ordering::Acquire) {
            let stopped = *stopped_at.get_or_insert_with(|| {
                at_stop = acknowledged.len();
                Instant::now()
            });
            if acknowledged.len() as u64 >= expected.load(Ordering::Acquire) {
                report(&mut ack_latencies, acknowledged.len());
                return Ok((acknowledged, None));
            }
            if stopped.elapsed() > CONSUMER_DRAIN_DEADLINE {
                let shortfall = format!(
                    "the consumer acknowledged {} of {} events ({at_stop} when the load \
                     stopped); pulls since, by disposition [unspecified, ready, timed out, \
                     bounded progress]: {dispositions:?}, {empty_pulls} empty; last status \
                     {last_status:?}",
                    acknowledged.len(),
                    expected.load(Ordering::Acquire)
                );
                report(&mut ack_latencies, acknowledged.len());
                return Ok((acknowledged, Some(shortfall)));
            }
        }
        let response = rpc(
            "consumer pull",
            client.consume_event_stream(
                v1::ConsumeEventStreamRequest {
                    request_id: request_id()?,
                    selection: Some(consumer_selection(&module_hash, 0)),
                    batch_limit: CONSUMER_BATCH,
                    in_flight_limit: CONSUMER_BATCH,
                    lease_seconds: 30,
                    maximum_wait_nanos: 200_000_000,
                    progress_cursor: progress_cursor.clone(),
                },
                &metadata,
            ),
        )
        .await?;
        if let Some(status) = response.protected_status.as_ref() {
            progress_cursor.clone_from(&status.progress_cursor);
        }
        if stopped_at.is_some() {
            let slot = usize::try_from(response.disposition).unwrap_or(0).min(3);
            dispositions[slot] += 1;
            if response.events.is_empty() {
                empty_pulls += 1;
            }
            last_status.clone_from(&response.status);
        }
        let history_incarnation = response
            .status
            .as_ref()
            .map_or(0, |status| status.history_incarnation);
        for consumed in response.events {
            let event = consumed
                .event
                .ok_or_else(|| failure("a consumed event has no body"))?;
            let event_id = event
                .event_id
                .ok_or_else(|| failure("a consumed event has no id"))?;
            let sent = Instant::now();
            let result = rpc(
                "consumer acknowledgement",
                client.acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: request_id()?,
                        selection: Some(consumer_selection(&module_hash, 0)),
                        history_incarnation: event.history_incarnation.max(history_incarnation),
                        leases: vec![v1::EventLeaseEvidence {
                            event_id: Some(event_id),
                            lease_token: consumed.lease_token,
                        }],
                    },
                    &metadata,
                ),
            )
            .await?;
            ack_latencies.push(sent.elapsed());
            let results = result
                .acknowledgements
                .iter()
                .map(|answer| answer.result)
                .collect::<Vec<_>>();
            if results != [v1::EventConsumerMutationResult::Applied as i32] {
                return Err(failure(format!(
                    "acknowledging event {} returned {results:?}",
                    event_id.commit_sequence
                )));
            }
            acknowledged.push(event_id.commit_sequence);
        }
    }
}

/// Whether the consumer checkpoint is short of its partition's `head`.
async fn consumer_checkpoint_defect(
    address: SocketAddr,
    selection: v1::EventConsumerSelection,
    metadata: &CallMetadata,
    head: Option<u64>,
) -> TestResult<Option<String>> {
    let mut client = connect(address).await?;
    let status = rpc(
        "consumer status",
        client.get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: request_id()?,
                selection: Some(selection),
            },
            metadata,
        ),
    )
    .await?;
    let checkpoint = match status.result {
        Some(v1::get_event_stream_consumer_status_response::Result::Found(found)) => found
            .checkpoint
            .and_then(|checkpoint| checkpoint.position)
            .and_then(|position| match position {
                v1::event_consumer_checkpoint::Position::AfterEventId(event_id) => {
                    Some(event_id.commit_sequence)
                }
                v1::event_consumer_checkpoint::Position::BeforeFirst(_) => None,
            }),
        other => return Ok(Some(format!("the consumer status was {other:?}"))),
    };
    Ok((checkpoint != head).then(|| {
        format!("the consumer checkpoint {checkpoint:?} is not its partition head {head:?}")
    }))
}

// req: EFF-002, CON-002, CON-003, CON-004, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_delivery_beside_ordered_writes_never_drains() -> TestResult<()> {
    // ADR-0418's Checks bound the lag "with the sink not slow": the outbox
    // delivers to an in-memory webhook sink that accepts every event as soon
    // as it is read, so delivery, not the sink, is measured. The database and
    // its journal stay on disk.
    let sink = MemorySink::start()?;
    let mut database = Database::configured_with(
        "journaled-transitions",
        Profile::Standard,
        false,
        &sink.configuration(),
    )?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    for client_index in 0..CLIENTS {
        let response = execute_raw(&mut client, &budget_for(client_index), &metadata).await?;
        if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("budget {client_index} was not created")));
        }
    }
    let (module_hash, consumer) = consumer_metadata(&database, address).await?;
    let status_selection = consumer_selection(&module_hash, 0);
    let status_metadata = consumer.clone();

    let stop = Arc::new(AtomicBool::new(false));
    let consumer_expected = Arc::new(AtomicU64::new(u64::MAX));
    let consuming = tokio::spawn(consume(
        address,
        module_hash,
        consumer,
        Arc::clone(&stop),
        Arc::clone(&consumer_expected),
    ));
    let writing = tokio::spawn(allocate_until_stopped(
        address,
        metadata.clone(),
        Arc::clone(&stop),
    ));
    let started = Instant::now();
    tokio::time::sleep(LOAD).await;
    stop.store(true, Ordering::Release);
    // Every failure past here names what was measured before it, so a
    // failing run explains itself (lag, drain, connections).
    let mut measured = Measured::default();
    let allocated = writing
        .await
        .map_err(|error| measured.failed("the writers panicked", error))?
        .map_err(|error| measured.failed("the writers failed", error))?;
    let elapsed = started.elapsed();
    let rate = allocated.len() as f64 / elapsed.as_secs_f64();
    measured.load = Some((allocated.len(), elapsed));
    let partition = allocated.iter().filter(|entry| entry.client == 0).count();
    consumer_expected.store(u64::try_from(partition)?, Ordering::Release);

    // The backlog empties within its bound once the load stops.
    let drain_started = Instant::now();
    database
        .wait_for_outbox_idle(address)
        .await
        .map_err(|error| {
            measured.drained = Some(drain_started.elapsed());
            measured.failed("the outbox never went idle", error)
        })?;
    let drained = drain_started.elapsed();
    measured.drained = Some(drained);
    let expected_partition = {
        let mut sequences = allocated
            .iter()
            .filter(|entry| entry.client == 0)
            .map(|entry| entry.commit_sequence)
            .collect::<Vec<_>>();
        sequences.sort_unstable();
        sequences
    };
    // The consumer's outcome is a defect beside the delivery measurements,
    // so a failing consumer still reports how delivery fared.
    let consumer_defect = match consuming
        .await
        .map_err(|error| measured.failed("the consumer panicked", error))?
    {
        Err(error) => Some(error.to_string()),
        Ok((consumed, Some(shortfall))) => {
            let acknowledged = consumed
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            let missing = expected_partition
                .iter()
                .copied()
                .filter(|sequence| !acknowledged.contains(sequence))
                .collect::<Vec<_>>();
            Some(format!(
                "{shortfall}; {} unacknowledged, first {:?}, last {:?}; acknowledged in order: {}; \
                 last acknowledged {:?}",
                missing.len(),
                &missing[..missing.len().min(8)],
                missing.last(),
                consumed.windows(2).all(|pair| pair[0] < pair[1]),
                consumed.last()
            ))
        }
        Ok((consumed, None)) if consumed != expected_partition => Some(format!(
            "the consumer acknowledged {} events, not its partition's {} in order",
            consumed.len(),
            expected_partition.len()
        )),
        Ok(_) => {
            consumer_checkpoint_defect(
                address,
                status_selection,
                &status_metadata,
                expected_partition.last().copied(),
            )
            .await?
        }
    };

    let (stdout, stderr) = daemon
        .shutdown()
        .map_err(|error| measured.failed("the daemon did not shut down", error))?;
    let sink = sink
        .finish()
        .map_err(|error| measured.failed("the sink did not finish", error))?;
    measured.sink = Some((sink.connections, sink.received.len(), sink.service));
    let lags = delivered_exactly_once(&allocated, &sink.received)
        .map_err(|error| measured.failed("delivery was not exactly once", error))?;
    let p99 = percentile(&lags, 0.99);
    let max = lags.last().copied().unwrap_or_default();
    eprintln!(
        "journaled-transitions: {} unpaced allocations in {elapsed:?} ({rate:.0} per second at \
         {CLIENTS} clients), lag p99 {p99:?} max {max:?}, backlog empty {drained:?} after the \
         load; the sink took {} connections for {} deliveries and served them in {:?}",
        allocated.len(),
        sink.connections,
        sink.received.len(),
        sink.service
    );
    let census = SpareCensus::parse(&stderr)?;
    let all = stdout
        .iter()
        .chain(stderr.iter())
        .cloned()
        .collect::<Vec<_>>();
    let stages = native_stage_counts(&all)?;
    eprintln!("journaled-transitions: {census:?} {stages:?}");
    let drains = DRAIN_STAGES
        .iter()
        .filter(|stage| stages.get(**stage) != Some(&0))
        .collect::<Vec<_>>();
    let sealed = database
        .sealed_extents_rotated_full(TEST_STANDARD_DATA_BYTES, STANDARD_MAX_PADDED_FRAME)?;
    let mut defects = consumer_defect.into_iter().collect::<Vec<_>>();
    if p99 > MAX_P99_LAG || max > MAX_LAG {
        defects.push(format!(
            "delivery lagged the ordered writes: p99 {p99:?}, max {max:?}"
        ));
    }
    // The webhook connector keeps its connection alive: a reconnect is the
    // exception (the peer closed it, or it idled out), never per event.
    let deliveries = u64::try_from(sink.received.len())?;
    if sink.connections > 1 + deliveries / DELIVERIES_PER_CONNECTION {
        defects.push(format!(
            "the connector opened {} connections for {} deliveries",
            sink.connections,
            sink.received.len()
        ));
    }
    if drained > BACKLOG_EMPTIES_WITHIN {
        defects.push(format!("the backlog took {drained:?} to empty"));
    }
    if !drains.is_empty() {
        defects.push(format!(
            "outbox or consumer transitions drained or committed directly: {drains:?}"
        ));
    }
    if census.get("in_place_on_demand")? != 0 {
        defects.push("a transition requested an on-demand checkpoint".to_owned());
    }
    match frame_census(&all) {
        Ok(frames) => {
            eprintln!("journaled-transitions: {frames:?}");
            // ADR-0418 Amendment 1: a transition frame that meets a journal
            // ceiling takes every journaled write's bounded backpressure;
            // steady-state delivery never meets one.
            let ceiling_waits = frames.get("ceiling_waits").copied().unwrap_or(u64::MAX);
            if ceiling_waits != 0 {
                defects.push(format!(
                    "{ceiling_waits} transition frames waited at a journal ceiling"
                ));
            }
            // Writer-lease cost per delivered event: the reciprocal check
            // decodes an event's command segment under the lease; a claim and
            // its success observing the same unchanged row bytes decode it
            // once between them.
            let delivered_events = frames.get("success_transitions").copied().unwrap_or(0);
            let decodes = frames.get("observe_decodes").copied().unwrap_or(u64::MAX);
            if delivered_events == 0 || decodes > delivered_events {
                defects.push(format!(
                    "{decodes} full segment decodes under the writer lease for \
                     {delivered_events} delivered events; at most one per event"
                ));
            }
        }
        Err(error) => defects.push(error.to_string()),
    }
    // ADR-0418's Checks: "no extent rotates before fullness". A fullness
    // rotation that finds its spare unready and completes one on its own path
    // (`rotation_waits`) still rotates only at fullness, so it is reported,
    // not refused.
    eprintln!(
        "journaled-transitions: rotation_waits {}",
        census.get("rotation_waits")?
    );
    if census.get("rotations_reanchor")? != 0
        || u64::try_from(sealed)? != census.get("rotations_fullness")?
    {
        defects.push("the journal rotated before an extent was full".to_owned());
    }
    if !defects.is_empty() {
        measured.lag = Some((p99, max));
        return Err(measured.failed("sustained delivery", defects.join("; ")));
    }
    Ok(())
}

/// What the sustained case measured before it failed: its load, the
/// backlog's drain, the sink's connections and the delivery lag.
#[derive(Default)]
struct Measured {
    /// Allocations and the load's duration.
    load: Option<(usize, Duration)>,
    /// Time from the end of the load to an idle outbox (or to the failure).
    drained: Option<Duration>,
    /// Sink connections, deliveries and service time.
    sink: Option<(u64, usize, Duration)>,
    /// Lag p99 and max.
    lag: Option<(Duration, Duration)>,
}
impl Measured {
    fn failed(
        &self,
        what: &str,
        error: impl std::fmt::Display,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        failure(format!(
            "{what}: {error}; measured: load {:?} ({CLIENTS} clients), backlog drain {:?} \
             (bound {BACKLOG_EMPTIES_WITHIN:?}), sink connections/deliveries/service {:?}, \
             lag p99/max {:?} (bounds {MAX_P99_LAG:?}/{MAX_LAG:?})",
            self.load, self.drained, self.sink, self.lag
        ))
    }
}

/// The last outbox transition frame census line, as `label -> value`.
fn frame_census(lines: &[String]) -> TestResult<std::collections::BTreeMap<String, u64>> {
    let line = lines
        .iter()
        .rev()
        .find_map(|line| {
            line.find("riffdb-outbox-transition-frames-v1")
                .map(|start| &line[start..])
        })
        .ok_or_else(|| failure("the daemon emitted no outbox transition frame census"))?;
    let mut values = std::collections::BTreeMap::new();
    for field in line.split('\t').skip(1) {
        let (label, value) = field
            .split_once('=')
            .ok_or_else(|| failure(format!("malformed census field {field}")))?;
        let value = value
            .trim_end_matches(['"', '}'])
            .parse::<u64>()
            .map_err(|_| failure(format!("malformed census field {field}")))?;
        values.insert(label.to_owned(), value);
    }
    Ok(values)
}

/// The serial emitter's load: ordered writers beside it for this long.
const SERIAL_LOAD: Duration = Duration::from_secs(10);
/// The serial emitter's client; the ordered writers are clients after it.
const SERIAL_EMITTER: u64 = 0;

/// An ordered write that emits nothing: a new budget for `client`, one per
/// `ordinal`, in a fiscal year no allocation uses.
fn silent_budget_for(
    client: u64,
    ordinal: u64,
) -> riffdb_client_rust::generated::legal_spend::CreateBudget {
    let mut budget = budget_for(client);
    budget.idempotency_key = format!("serial-budget-{client}-{ordinal}");
    budget.fiscal_year = 3_000 + i64::try_from(ordinal).unwrap_or(i64::MAX - 3_000);
    budget
}

/// One emitter commits event-emitting allocations one at a time, with no
/// pause, beside `CLIENTS` ordered writers that emit nothing, as
/// perf-surface's outbox variant does at a 0 ms pause. Each event then sits
/// in its own command segment, and a dispatch page claims and succeeds it in
/// two writes, each re-reading the segment's row under its own writer lease.
/// Decoding is pure in those bytes, so the page decodes the segment at most
/// once between them: the census counts at most one full segment decode
/// under the writer lease per delivered event (`ADR-0418` decision 3 and its
/// scale test, writer-lease residence limited to in-memory staging).
// req: EFF-002, CON-002, CON-004
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_emitter_decodes_each_segment_at_most_once_per_delivered_event() -> TestResult<()>
{
    let mut database = Database::with_outbox("serial-emitter", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    let response = execute_raw(&mut client, &budget_for(SERIAL_EMITTER), &metadata).await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure("the emitter's budget was not created"));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 1..=CLIENTS {
        let stop = Arc::clone(&stop);
        let metadata = metadata.clone();
        let mut client = connect(address).await?;
        writers.push(tokio::spawn(async move {
            let mut ordinal = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let response =
                    execute_raw(&mut client, &silent_budget_for(writer, ordinal), &metadata)
                        .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "ordered write {writer}/{ordinal} completed as {}",
                        response.status
                    )));
                }
                ordinal += 1;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(ordinal)
        }));
    }
    let emitter = {
        let stop = Arc::clone(&stop);
        let metadata = metadata.clone();
        let mut client = connect(address).await?;
        tokio::spawn(async move {
            let mut emitted = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let response = execute_raw(
                    &mut client,
                    &allocation_for(SERIAL_EMITTER, emitted),
                    &metadata,
                )
                .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "emission {emitted} completed as {}",
                        response.status
                    )));
                }
                emitted += 1;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(emitted)
        })
    };
    tokio::time::sleep(SERIAL_LOAD).await;
    stop.store(true, Ordering::Release);
    let emitted = emitter.await??;
    let mut ordered = 0;
    for writer in writers {
        ordered += writer.await??;
    }
    database.wait_for_outbox_idle(address).await?;

    let (stdout, stderr) = daemon.shutdown()?;
    let all = stdout
        .iter()
        .chain(stderr.iter())
        .cloned()
        .collect::<Vec<_>>();
    let frames = frame_census(&all)?;
    eprintln!(
        "journaled-transitions: serial emitter, {emitted} events beside {ordered} ordered \
         writes: {frames:?}"
    );
    let delivered = frames.get("success_transitions").copied().unwrap_or(0);
    let decodes = frames.get("observe_decodes").copied().unwrap_or(u64::MAX);
    if emitted == 0 || delivered < emitted {
        return Err(failure(format!(
            "{delivered} events delivered of {emitted} emitted"
        )));
    }
    if decodes > delivered {
        return Err(failure(format!(
            "{decodes} full segment decodes under the writer lease for {delivered} delivered \
             events; at most one per event"
        )));
    }
    Ok(())
}

/// Events one serial emitter leaves pending: more than two full 64-event
/// pages, so delivering them commits combined success-and-claim frames.
const BACKLOG_EVENTS: u64 = 140;

/// One emitter commits event-emitting allocations one at a time with no
/// outbox configured, so each event sits pending in its own command segment;
/// the daemon then restarts with its outbox and delivers the backlog in full
/// pages. A page's claim commits in the previous page's frame and its success
/// in its own (`ADR-0418` Amendment 2), so the dispatch scope that reuses a
/// decoded segment spans two dispatches. The census still counts at most one
/// full segment decode under the writer lease per delivered event.
// req: EFF-002, CON-002, CON-004
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_of_single_command_segments_decodes_each_at_most_once() -> TestResult<()> {
    let mut database = Database::new("serial-backlog", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    let response = execute_raw(&mut client, &budget_for(SERIAL_EMITTER), &metadata).await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure("the emitter's budget was not created"));
    }
    for ordinal in 0..BACKLOG_EVENTS {
        let response = execute_raw(
            &mut client,
            &allocation_for(SERIAL_EMITTER, ordinal),
            &metadata,
        )
        .await?;
        if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!(
                "emission {ordinal} completed as {}",
                response.status
            )));
        }
    }
    drop(client);
    daemon.shutdown()?;

    database.outbox = true;
    database.write_configuration()?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.wait_for_outbox_idle(address).await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let all = stdout
        .iter()
        .chain(stderr.iter())
        .cloned()
        .collect::<Vec<_>>();
    let frames = frame_census(&all)?;
    eprintln!("journaled-transitions: backlog of {BACKLOG_EVENTS} events: {frames:?}");
    let field = |name: &str| {
        frames
            .get(name)
            .copied()
            .ok_or_else(|| failure(format!("the frame census has no {name}")))
    };
    let delivered = field("success_transitions")?;
    let decodes = field("observe_decodes")?;
    if delivered < BACKLOG_EVENTS {
        return Err(failure(format!(
            "{delivered} events delivered of {BACKLOG_EVENTS} pending"
        )));
    }
    if field("combined_frames")? == 0 {
        return Err(failure("the backlog committed no combined frame"));
    }
    if decodes > delivered {
        return Err(failure(format!(
            "{decodes} full segment decodes under the writer lease for {delivered} delivered \
             events; at most one per event"
        )));
    }
    Ok(())
}

/// The emitter's pause between event-emitting commands in the paced shape
/// below, perf-surface's outbox variant at a 10 ms pause.
const EMITTER_PAUSE: Duration = Duration::from_millis(10);
/// How many more commands per thousand a round with the hold may find
/// behind a transition-only sync than its paired round with the hold
/// disabled, as the median over the paired rounds.
/// The hold's own decision is proven deterministically by the lane's
/// explicit-schedule test
/// (`a_command_is_never_held_and_a_transition_group_is_held_at_most_the_bound`);
/// this daemon ratio is a reported metric, compared only between the paired
/// rounds of one test run because both follow the host's contention. Two
/// consecutive runs, as this test first compared, let the load change
/// between them: under bounded CPU load the baseline alone ranged from 23 to
/// 92 per thousand over ten runs. On a quiet host the hold
/// cut it from 84 to 26 to 29 per thousand; at a load average of 18 to 22 it
/// raised it, 42 to 83, 48 to 68 and 52 to 69, because the writer's next
/// command then follows its sync by more than the hold. The tolerance bounds
/// that regression, not the benefit. Paired under eight CPU burners on a
/// shared 32-core host, the median difference ranged from -63 to 72 over 20
/// runs (one run's five pairs all lay between 46 and 103); with a 4 ms
/// forced wait injected into every transition-only sync it ranged from 145
/// to 161 over five runs, with and without the burners. The tolerance lies
/// between the two.
const HOLD_TOLERANCE_PERMILLE: i64 = 110;
/// Paired rounds, one with the hold disabled and one with it, alternating
/// which runs first, so the host's load reaches both sides of each pair and
/// drift over the test cancels; an odd count gives an exact median.
const HOLD_PAIRS: usize = 5;
/// The paced workload of one round.
const HOLD_ROUND_LOAD: Duration = Duration::from_secs(4);
/// Ordered writers beside the emitter. Perf-surface measures one in a
/// release build; a debug daemon spends several milliseconds of CPU on each
/// command, so one writer seldom has a command in flight when a transition
/// group syncs, and four restore the release build's command cadence.
const HOLD_WRITERS: u64 = 4;

/// One paced-emitter run: ordered writers commit without pause beside an
/// emitter that commits an event every 10 ms, through a daemon started with
/// `environment`. Returns the commands the census found submitted while a
/// group of transition frames alone was syncing, and all synced commands.
async fn commands_behind_transition_syncs(
    label: &str,
    environment: &[(&str, &str)],
    load: Duration,
) -> TestResult<(u64, u64)> {
    // The database and its journal sit on a disk, whose syncs the census
    // measures; the sink's own commits stay off it, as in the sustained
    // case, so only the journal lane's syncs are measured.
    let mut database = Database::with_outbox_on_disk(label, Profile::Standard)?;
    database.spool_outbox_in_memory(&format!("{label}-spool"))?;
    let daemon = Daemon::spawn(&database, environment)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    for client_index in 0..=HOLD_WRITERS {
        let response = execute_raw(&mut client, &budget_for(client_index), &metadata).await?;
        if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("budget {client_index} was not created")));
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 1..=HOLD_WRITERS {
        let stop = Arc::clone(&stop);
        let metadata = metadata.clone();
        let mut client = connect(address).await?;
        writers.push(tokio::spawn(async move {
            let mut ordinal = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let response =
                    execute_raw(&mut client, &silent_budget_for(writer, ordinal), &metadata)
                        .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "ordered write {writer}/{ordinal} completed as {}",
                        response.status
                    )));
                }
                ordinal += 1;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(ordinal)
        }));
    }
    let emitter = {
        let stop = Arc::clone(&stop);
        let metadata = metadata.clone();
        let mut client = connect(address).await?;
        tokio::spawn(async move {
            let mut emitted = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let response = execute_raw(
                    &mut client,
                    &allocation_for(SERIAL_EMITTER, emitted),
                    &metadata,
                )
                .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "emission {emitted} completed as {}",
                        response.status
                    )));
                }
                emitted += 1;
                // The workload's pacing, not a synchronization.
                tokio::time::sleep(EMITTER_PAUSE).await;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(emitted)
        })
    };
    tokio::time::sleep(load).await;
    stop.store(true, Ordering::Release);
    let emitted = emitter.await??;
    let mut ordered = 0;
    for writer in writers {
        ordered += writer.await??;
    }
    database.wait_for_outbox_idle(address).await?;

    let (stdout, stderr) = daemon.shutdown()?;
    let all = stdout
        .iter()
        .chain(stderr.iter())
        .cloned()
        .collect::<Vec<_>>();
    let frames = frame_census(&all)?;
    eprintln!(
        "journaled-transitions: paced emitter ({label}), {emitted} events beside {ordered} \
         ordered writes: {frames:?}"
    );
    let field = |name: &str| {
        frames
            .get(name)
            .copied()
            .ok_or_else(|| failure(format!("the frame census has no {name}")))
    };
    let delivered = field("success_transitions")?;
    if emitted == 0 || delivered < emitted {
        return Err(failure(format!(
            "{delivered} events delivered of {emitted} emitted"
        )));
    }
    let commands = field("synced_commands")?;
    if commands == 0 {
        return Err(failure("no ordered command was synced"));
    }
    Ok((field("commands_behind_transition_sync")?, commands))
}

/// Transition frames share the ordered writer's group sync (`ADR-0418`
/// decision 1): a group of transition frames alone waits up to 2 ms for an
/// active writer's next command and syncs with it. The same paced workload
/// runs in [`HOLD_PAIRS`] pairs of rounds, one with the hold disabled through
/// a test-fixtures hook and one with it, alternating which side of a pair
/// runs first, so host load reaches both sides alike. The median over the
/// pairs of the rounds' difference in commands per thousand behind a
/// transition-only sync may be at most `HOLD_TOLERANCE_PERMILLE`. Every
/// round is reported.
// req: EFF-002, CON-002
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordered_writer_seldom_waits_behind_a_transition_only_sync() -> TestResult<()> {
    let per_thousand = |(behind, commands): (u64, u64)| -> TestResult<i64> {
        let ratio = behind
            .checked_mul(1_000)
            .and_then(|scaled| scaled.checked_div(commands))
            .ok_or_else(|| failure("a round synced no ordered command"))?;
        Ok(i64::try_from(ratio).unwrap_or(i64::MAX))
    };
    let mut differences = Vec::with_capacity(HOLD_PAIRS);
    for pair in 0..HOLD_PAIRS {
        let mut baseline = None;
        let mut held = None;
        for hold in [pair % 2 == 1, pair % 2 == 0] {
            if hold {
                held = Some(per_thousand(
                    commands_behind_transition_syncs(
                        &format!("transition-hold-{pair}"),
                        &[],
                        HOLD_ROUND_LOAD,
                    )
                    .await?,
                )?);
            } else {
                baseline = Some(per_thousand(
                    commands_behind_transition_syncs(
                        &format!("transition-hold-off-{pair}"),
                        &[("RIFFDB_TEST_DISABLE_TRANSITION_HOLD", "1")],
                        HOLD_ROUND_LOAD,
                    )
                    .await?,
                )?);
            }
        }
        let (Some(baseline), Some(held)) = (baseline, held) else {
            return Err(failure("a pair ran without both rounds"));
        };
        eprintln!(
            "journaled-transitions: pair {pair}, commands behind a transition-only sync per \
             thousand: without the hold {baseline}, with it {held}"
        );
        differences.push(held - baseline);
    }
    differences.sort_unstable();
    let median = differences[HOLD_PAIRS / 2];
    eprintln!(
        "journaled-transitions: paired differences per thousand {differences:?}, median {median}"
    );
    if median > HOLD_TOLERANCE_PERMILLE {
        return Err(failure(format!(
            "with the hold, a median {median} more commands per thousand behind a \
             transition-only sync than without it over {HOLD_PAIRS} paired rounds \
             ({differences:?}); at most {HOLD_TOLERANCE_PERMILLE}"
        )));
    }
    Ok(())
}

/// Every file under `root`, by relative path, with its bytes.
fn file_snapshot(
    root: &std::path::Path,
) -> TestResult<std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let bytes = std::fs::read(&path)?;
                files.insert(path.strip_prefix(root)?.to_path_buf(), bytes);
            }
        }
    }
    Ok(files)
}

/// Allocations a stopped store holds in its journal suffix for the status
/// test: each emits an event the outbox delivers, so the suffix carries
/// command frames and outbox transition frames.
const STATUS_ALLOCATIONS: u64 = 64;

/// `riffdb retention status` on a stopped Compact store reads its recovered
/// checkpoint-plus-suffix state and writes nothing: every file stays
/// byte-identical, no file appears or goes (no extent is sealed, renamed,
/// created or restamped in the Standard profile), and the durable head it
/// fences at is the last acknowledged command, which only the suffix holds.
/// Repeating it changes nothing either (`REC-001`).
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_retention_status_on_a_stopped_compact_store_writes_nothing() -> TestResult<()> {
    let mut database = Database::with_outbox("status-read-only", Profile::Compact)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    let response = execute_raw(&mut client, &budget_for(0), &metadata).await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure("the budget was not created"));
    }
    let mut head = 0;
    for ordinal in 0..STATUS_ALLOCATIONS {
        let response = execute_raw(&mut client, &allocation_for(0, ordinal), &metadata).await?;
        if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("allocation {ordinal} was not committed")));
        }
        head = response.commit_sequence;
    }
    database.wait_for_outbox_idle(address).await?;
    daemon.shutdown()?;

    let before = file_snapshot(&database.root)?;
    if !before
        .keys()
        .any(|path| path.to_string_lossy().ends_with(".riffjournal"))
    {
        return Err(failure(format!(
            "the stopped store has no journal extent: {:?}",
            before.keys().collect::<Vec<_>>()
        )));
    }
    for round in 0..2 {
        let status = riffdb_storage_redb::RedbOfflineRetention::bind(&database.database)
            .status()
            .map_err(|error| failure(format!("offline retention status: {error:?}")))?;
        let after = file_snapshot(&database.root)?;
        let mut defects = Vec::new();
        let (before_paths, after_paths) = (
            before.keys().collect::<Vec<_>>(),
            after.keys().collect::<Vec<_>>(),
        );
        if before_paths != after_paths {
            defects.push(format!(
                "status changed the files from {before_paths:?} to {after_paths:?}"
            ));
        }
        for (path, bytes) in &before {
            if after.get(path).is_some_and(|after| after != bytes) {
                defects.push(format!(
                    "status changed {} ({} bytes before, {:?} after)",
                    path.display(),
                    bytes.len(),
                    after.get(path).map(Vec::len)
                ));
            }
        }
        if status.max_permissible_watermark != Some(head) {
            defects.push(format!(
                "status fenced at {:?}, not the durable head {head}",
                status.max_permissible_watermark
            ));
        }
        if !defects.is_empty() {
            return Err(failure(format!("round {round}: {}", defects.join("; "))));
        }
    }
    Ok(())
}

/// A stopped compact store whose outbox transitions sit in its journal
/// suffix: a budget, `STATUS_ALLOCATIONS` allocations and their delivery.
/// With `kill` the daemon is killed rather than shut down, leaving the
/// engine not cleanly closed.
async fn stopped_store_with_a_suffix(label: &str, kill: bool) -> TestResult<Database> {
    let mut database = Database::with_outbox(label, Profile::Compact)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    let response = execute_raw(&mut client, &budget_for(0), &metadata).await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure("the budget was not created"));
    }
    for ordinal in 0..STATUS_ALLOCATIONS {
        let response = execute_raw(&mut client, &allocation_for(0, ordinal), &metadata).await?;
        if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("allocation {ordinal} was not committed")));
        }
    }
    database.wait_for_outbox_idle(address).await?;
    if kill {
        // Dropping a running daemon kills it.
        drop(daemon);
    } else {
        daemon.shutdown()?;
    }
    Ok(database)
}

/// Offline retention status replays the journal suffix into an in-memory
/// view of bounded size, over an engine a killed daemon left to be
/// repaired. A store whose repair or replay would grow the view past its
/// bound is refused as a limit, never as corrupt data or an unavailable
/// store: the store is intact, and starting the daemon once to recover and
/// checkpoint it lets status run (`ADR-0418` decision 1). The bound is
/// lowered through a test-fixtures hook, in 4 KiB steps from one block up
/// to the first bound the view fits, so the refusal is seen wherever in the
/// open, repair or replay the view first outgrows it. No refusal changes a
/// file. Before the refusal was typed, every bound below the view's size
/// refused as `Unavailable`.
// req: REC-001
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_retention_status_past_its_view_bound_refuses_as_a_limit() -> TestResult<()> {
    let database = stopped_store_with_a_suffix("status-view-bound", true).await?;
    let before = file_snapshot(&database.root)?;
    let mut refused = 0;
    let mut defects = Vec::new();
    for step in 1..=STATUS_VIEW_TEST_STEPS {
        let limit = step * 4096;
        match riffdb_storage_redb::RedbOfflineRetention::bind(&database.database)
            .with_status_view_limit_for_test(limit)
            .status()
        {
            // Every larger bound fits the view too.
            Ok(_) => break,
            Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::LimitExceeded => {
                refused += 1;
            }
            Err(error) => defects.push(format!("{limit} bytes: {:?}", error.kind())),
        }
    }
    if !defects.is_empty() {
        return Err(failure(format!(
            "status past its view bound refused other than as a limit: {}",
            defects.join(", ")
        )));
    }
    if refused == 0 || refused == STATUS_VIEW_TEST_STEPS {
        return Err(failure(format!(
            "{refused} of {STATUS_VIEW_TEST_STEPS} bounds refused; the ladder must span the view"
        )));
    }
    if file_snapshot(&database.root)? != before {
        return Err(failure("a refused status changed the store's files"));
    }
    Ok(())
}

/// The lowered status view bounds tried, in 4 KiB steps: from one block,
/// which the view's repair outgrows, to 512 KiB, which it fits.
#[cfg(feature = "test-fixtures")]
const STATUS_VIEW_TEST_STEPS: u64 = 128;

/// While offline retention status reads a store, a daemon cannot open it,
/// whether the engine was closed cleanly or the daemon was killed and left
/// it to be repaired: status holds the store's shared lock either way, and
/// the daemon refuses to start. Once status ends the daemon opens it.
// req: REC-001
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_retention_status_holds_a_stopped_or_killed_store_against_a_daemon()
-> TestResult<()> {
    for kill in [false, true] {
        let label = if kill {
            "status-lock-killed"
        } else {
            "status-lock-clean"
        };
        let database = stopped_store_with_a_suffix(label, kill).await?;
        let hold = riffdb_storage_redb::RedbOfflineRetention::bind(&database.database)
            .hold_status_view_for_test()
            .map_err(|error| failure(format!("{label}: status view: {error:?}")))?;
        let mut refused = database.spawn(None)?;
        if refused.address().is_ok() {
            return Err(failure(format!(
                "{label}: a daemon opened the store while status read it"
            )));
        }
        let status = refused.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
        if status.success() {
            return Err(failure(format!(
                "{label}: the refused daemon exited successfully"
            )));
        }
        drop(hold);
        let daemon = database.spawn(None)?;
        daemon.address()?;
        daemon.shutdown()?;
    }
    Ok(())
}
