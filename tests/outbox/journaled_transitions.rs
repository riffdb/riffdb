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

/// Ordered writers: ADR-0418's Checks name the C3D 32-client rate.
const CLIENTS: u64 = 32;
/// ADR-0418's Checks: the paced load runs for at least 60 seconds.
const LOAD: Duration = Duration::from_secs(60);
/// The calibration load: unpaced, long enough to build a backlog that keeps
/// the sink busy, so its delivery rate then is its capacity on this host.
const CALIBRATION: Duration = Duration::from_secs(7);
/// Delivery is measured over the calibration's later part, once the
/// backlog keeps the sink busy.
const CALIBRATION_SETTLE: Duration = Duration::from_secs(2);
/// ADR-0418's Checks bound the lag "with the sink not slow", so the paced
/// load must not exceed what the sink can absorb: the ordered writes run at
/// this fraction of the sink capacity measured on the running host.
const PACED_FRACTION_OF_SINK: f64 = 0.8;
/// Commit-to-sink lag bounds during the load, and the backlog bound after.
const MAX_P99_LAG: Duration = Duration::from_secs(1);
const MAX_LAG: Duration = Duration::from_secs(2);
const BACKLOG_EMPTIES_WITHIN: Duration = Duration::from_secs(5);
/// How often the pending delivery count is sampled.
const SAMPLE_PERIOD: Duration = Duration::from_millis(20);
/// The consumer's pull bounds.
const CONSUMER_BATCH: u32 = 64;
const CONSUMER_DRAIN_DEADLINE: Duration = Duration::from_secs(60);
/// Each client reconnects this often, as a long-running application would.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(60);
/// One acknowledged allocation: its client, ordinal, commit sequence, and
/// when its request was sent (an upper bound on its commit's start).
#[derive(Clone, Copy)]
struct Allocated {
    client: u64,
    ordinal: u64,
    commit_sequence: u64,
    sent: Instant,
}

/// `CLIENTS` clients allocate from ordinal `first` until `stop` is set:
/// unpaced when `rate` is `None`, otherwise together at `rate` per second on
/// one evenly spaced schedule.
async fn allocate_until_stopped(
    address: SocketAddr,
    metadata: CallMetadata,
    stop: Arc<AtomicBool>,
    acknowledged: Arc<AtomicU64>,
    first: u64,
    rate: Option<f64>,
) -> TestResult<Vec<Allocated>> {
    let mut tasks = Vec::new();
    let started = Instant::now();
    for client_index in 0..CLIENTS {
        let metadata = metadata.clone();
        let stop = Arc::clone(&stop);
        let acknowledged = Arc::clone(&acknowledged);
        let mut client = connect(address).await?;
        tasks.push(tokio::spawn(async move {
            let mut allocated = Vec::new();
            let mut connected = Instant::now();
            let mut ordinal = first;
            let mut issued = 0_u64;
            while !stop.load(Ordering::Acquire) {
                if let Some(rate) = rate {
                    // This client's next send is due at its slot in the
                    // schedule shared by every client.
                    let slot = (issued * CLIENTS + client_index) as f64 / rate;
                    let due = started + Duration::from_secs_f64(slot);
                    if due > Instant::now() {
                        tokio::time::sleep_until(due.into()).await;
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                    }
                    issued += 1;
                }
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
                acknowledged.fetch_add(1, Ordering::AcqRel);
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

/// Events delivered so far: acknowledged allocations less pending ones.
async fn delivered_so_far(
    address: SocketAddr,
    metadata: &CallMetadata,
    acknowledged: &AtomicU64,
) -> TestResult<(Instant, u64)> {
    let mut client = connect(address).await?;
    let emitted = acknowledged.load(Ordering::Acquire);
    let stats = rpc(
        "server statistics",
        client.stats(
            v1::StatsRequest {
                request_id: request_id()?,
            },
            metadata,
        ),
    )
    .await?;
    let pending = stats
        .pending_outbox_deliveries
        .ok_or_else(|| failure("the server reports no pending delivery count"))?;
    Ok((Instant::now(), emitted.saturating_sub(pending)))
}

/// The sink capacity measured on this host beside unpaced ordered writes:
/// the delivery rate while a backlog keeps the sink busy. Returns it, the
/// unpaced ordered-write rate, and the allocations made, once the backlog
/// has emptied.
async fn calibrate(
    database: &Database,
    address: SocketAddr,
    metadata: &CallMetadata,
    acknowledged: &Arc<AtomicU64>,
) -> TestResult<(f64, f64, Vec<Allocated>)> {
    let stop = Arc::new(AtomicBool::new(false));
    let writing = tokio::spawn(allocate_until_stopped(
        address,
        metadata.clone(),
        Arc::clone(&stop),
        Arc::clone(acknowledged),
        0,
        None,
    ));
    let started = Instant::now();
    tokio::time::sleep(CALIBRATION_SETTLE).await;
    let from = delivered_so_far(address, metadata, acknowledged).await?;
    tokio::time::sleep(CALIBRATION.saturating_sub(CALIBRATION_SETTLE)).await;
    let to = delivered_so_far(address, metadata, acknowledged).await?;
    let backlog = acknowledged.load(Ordering::Acquire) > to.1;
    stop.store(true, Ordering::Release);
    let allocated = writing.await??;
    let writes = allocated.len() as f64 / started.elapsed().as_secs_f64();
    let sink = to.1.saturating_sub(from.1) as f64 / to.0.duration_since(from.0).as_secs_f64();
    eprintln!(
        "journaled-transitions: calibration delivered {sink:.0} per second beside {writes:.0} \
         unpaced ordered writes per second; backlog {}",
        acknowledged.load(Ordering::Acquire).saturating_sub(to.1)
    );
    database.wait_for_outbox_idle(address).await?;
    // Without a backlog the sink kept up with unpaced writes, and its
    // capacity is at least the write rate.
    Ok((
        if backlog { sink } else { sink.max(writes) },
        writes,
        allocated,
    ))
}

/// Each event's commit-to-sink lag, conservatively: the outbox delivers in
/// event order, so the `i`th acknowledged event (in send order) after the
/// `before` already delivered is delivered no later than the first sample
/// whose delivered count reaches `before + i`. An event no sample saw
/// delivered lags until `end`.
fn lags(
    allocated: &[Allocated],
    before: u64,
    samples: &[(Instant, u64)],
    end: Instant,
) -> Vec<Duration> {
    let mut sent = allocated.iter().map(|entry| entry.sent).collect::<Vec<_>>();
    sent.sort_unstable();
    let mut lags = Vec::with_capacity(sent.len());
    let mut next = 0;
    for (index, sent) in sent.into_iter().enumerate() {
        let wanted = before + index as u64 + 1;
        while next < samples.len() && samples[next].1 < wanted {
            next += 1;
        }
        let delivered = samples.get(next).map_or(end, |(at, _)| *at);
        lags.push(delivered.saturating_duration_since(sent));
    }
    lags.sort_unstable();
    lags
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
) -> TestResult<Vec<u64>> {
    let mut client = connect(address).await?;
    let mut acknowledged = Vec::new();
    let mut progress_cursor = Vec::new();
    let mut stopped_at = None;
    loop {
        if stop.load(Ordering::Acquire) {
            let stopped = *stopped_at.get_or_insert_with(Instant::now);
            if acknowledged.len() as u64 >= expected.load(Ordering::Acquire) {
                return Ok(acknowledged);
            }
            if stopped.elapsed() > CONSUMER_DRAIN_DEADLINE {
                return Err(failure(format!(
                    "the consumer acknowledged {} of {} events",
                    acknowledged.len(),
                    expected.load(Ordering::Acquire)
                )));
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
            let result = rpc(
                "consumer acknowledgement",
                client.acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: request_id()?,
                        selection: Some(consumer_selection(&module_hash, 0)),
                        event_id: Some(event_id),
                        lease_token: consumed.lease_token,
                        history_incarnation: event.history_incarnation.max(history_incarnation),
                    },
                    &metadata,
                ),
            )
            .await?;
            if result.result != v1::EventConsumerMutationResult::Applied as i32 {
                return Err(failure(format!(
                    "acknowledging event {} returned {}",
                    event_id.commit_sequence, result.result
                )));
            }
            acknowledged.push(event_id.commit_sequence);
        }
    }
}

/// Every allocation's event is in the local archive once, with its own
/// matter, and the archive holds nothing else.
fn delivered_exactly_once(
    database: &Database,
    incarnation: u64,
    allocated: &[Allocated],
) -> TestResult<()> {
    let (archive, binding) = database.archive()?;
    let records = archive.observation()?.records();
    if records != u64::try_from(allocated.len())? {
        return Err(failure(format!(
            "the archive holds {records} records for {} allocations",
            allocated.len()
        )));
    }
    for entry in allocated {
        let mut key = [0; 36];
        key[..16].copy_from_slice(binding.as_bytes());
        key[16..24].copy_from_slice(&incarnation.to_be_bytes());
        key[24..32].copy_from_slice(&entry.commit_sequence.to_be_bytes());
        let record = archive.read(&key)?.ok_or_else(|| {
            failure(format!(
                "allocation {}/{} at sequence {} was never delivered",
                entry.client, entry.ordinal, entry.commit_sequence
            ))
        })?;
        let matter_id = matter(entry.client, entry.ordinal);
        if !record
            .event()
            .payload_encoded()
            .windows(matter_id.len())
            .any(|window| window == matter_id)
        {
            return Err(failure(format!(
                "the event at sequence {} does not carry its matter",
                entry.commit_sequence
            )));
        }
    }
    Ok(())
}

// req: EFF-002, CON-002, CON-003, CON-004, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_delivery_beside_ordered_writes_never_drains() -> TestResult<()> {
    let mut database = Database::with_outbox("journaled-transitions", Profile::Standard)?;
    // ADR-0418's Checks bound the lag "with the sink not slow". The durable
    // local sink commits each event with its own Immediate commit, so on the
    // database's device its capacity follows that device's flush latency and
    // falls below the paced rate whenever other I/O shares the device; the
    // spool goes to memory, and the database and its journal stay on disk.
    database.spool_outbox_in_memory("journaled-transitions-spool")?;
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

    // Calibrate before the consumer starts, so the paced load meets the
    // same sink the measurement saw.
    let acknowledged = Arc::new(AtomicU64::new(0));
    let (sink, unpaced, calibration) =
        calibrate(&database, address, &metadata, &acknowledged).await?;
    let paced = (sink * PACED_FRACTION_OF_SINK).min(unpaced);
    eprintln!(
        "journaled-transitions: sink capacity {sink:.0} events per second beside unpaced \
         ordered writes at {unpaced:.0} per second ({CLIENTS} clients); pacing ordered \
         writes at {paced:.0} per second"
    );
    let before = u64::try_from(calibration.len())?;
    let first = calibration
        .iter()
        .map(|entry| entry.ordinal + 1)
        .max()
        .unwrap_or(0);

    let stop = Arc::new(AtomicBool::new(false));
    let sampling = Arc::new(AtomicBool::new(false));
    let consumer_expected = Arc::new(AtomicU64::new(u64::MAX));
    let consuming = tokio::spawn(consume(
        address,
        module_hash,
        consumer,
        Arc::clone(&stop),
        Arc::clone(&consumer_expected),
    ));
    let samples = Arc::new(Mutex::new(Vec::new()));
    let sampler = {
        let sampling = Arc::clone(&sampling);
        let acknowledged = Arc::clone(&acknowledged);
        let samples = Arc::clone(&samples);
        let metadata = database.authenticated()?;
        let token = database.token.clone();
        tokio::spawn(async move {
            let shadow = SamplerDatabase {
                metadata,
                _token: token,
            };
            let taken = shadow.sample(address, sampling, acknowledged).await?;
            *samples.lock().map_err(|_| failure("sample lock"))? = taken;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
    };
    let writing = tokio::spawn(allocate_until_stopped(
        address,
        metadata.clone(),
        Arc::clone(&stop),
        Arc::clone(&acknowledged),
        first,
        Some(paced),
    ));
    let started = Instant::now();
    tokio::time::sleep(LOAD).await;
    stop.store(true, Ordering::Release);
    let loaded = writing.await??;
    let load_end = Instant::now();
    let elapsed = load_end.duration_since(started);
    let rate = loaded.len() as f64 / elapsed.as_secs_f64();
    let mut allocated = calibration;
    allocated.extend(loaded.iter().copied());
    let partition = allocated.iter().filter(|entry| entry.client == 0).count();
    consumer_expected.store(u64::try_from(partition)?, Ordering::Release);

    // The backlog empties within its bound once the load stops.
    let drain_started = Instant::now();
    database.wait_for_outbox_idle(address).await?;
    let drained = drain_started.elapsed();
    sampling.store(true, Ordering::Release);
    sampler.await??;
    let samples = samples.lock().map_err(|_| failure("sample lock"))?.clone();
    let lags = lags(&loaded, before, &samples, Instant::now());
    let p99 = percentile(&lags, 0.99);
    let max = lags.last().copied().unwrap_or_default();
    eprintln!(
        "journaled-transitions: {} paced allocations in {elapsed:?} ({rate:.0} per second at \
         {CLIENTS} clients, sink capacity {sink:.0}), lag p99 {p99:?} max {max:?}, backlog \
         empty {drained:?} after the load",
        loaded.len()
    );
    let consumed = consuming.await??;
    let expected_partition = {
        let mut sequences = allocated
            .iter()
            .filter(|entry| entry.client == 0)
            .map(|entry| entry.commit_sequence)
            .collect::<Vec<_>>();
        sequences.sort_unstable();
        sequences
    };
    if consumed != expected_partition {
        return Err(failure(format!(
            "the consumer acknowledged {} events, not its partition's {} in order",
            consumed.len(),
            expected_partition.len()
        )));
    }
    // The consumer checkpoint reaches the partition's head.
    let mut status_client = connect(address).await?;
    let status = rpc(
        "consumer status",
        status_client.get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: request_id()?,
                selection: Some(status_selection),
            },
            &status_metadata,
        ),
    )
    .await?;
    let head = expected_partition.last().copied();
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
        other => return Err(failure(format!("the consumer status was {other:?}"))),
    };
    if checkpoint != head {
        return Err(failure(format!(
            "the consumer checkpoint {checkpoint:?} is not its partition head {head:?}"
        )));
    }

    let incarnation = database.stats(address).await?.history_incarnation;
    let (stdout, stderr) = daemon.shutdown()?;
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
    let mut defects = Vec::new();
    if !drains.is_empty() {
        defects.push(format!(
            "outbox or consumer transitions drained or committed directly: {drains:?}"
        ));
    }
    if census.get("in_place_on_demand")? != 0 {
        defects.push("a transition requested an on-demand checkpoint".to_owned());
    }
    // Writer-lease cost per delivered event: the reciprocal check decodes an
    // event's command segment under the lease; a claim and its success
    // observing the same unchanged row bytes decode it once between them.
    let frames = frame_census(&all)?;
    eprintln!("journaled-transitions: {frames:?}");
    let delivered_events = frames.get("success_transitions").copied().unwrap_or(0);
    let decodes = frames.get("observe_decodes").copied().unwrap_or(u64::MAX);
    if delivered_events == 0 || decodes > delivered_events {
        defects.push(format!(
            "{decodes} full segment decodes under the writer lease for {delivered_events} \
             delivered events; at most one per event"
        ));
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
    if p99 > MAX_P99_LAG || max > MAX_LAG {
        defects.push(format!(
            "delivery lagged the ordered writes: p99 {p99:?}, max {max:?}"
        ));
    }
    if drained > BACKLOG_EMPTIES_WITHIN {
        defects.push(format!("the backlog took {drained:?} to empty"));
    }
    if !defects.is_empty() {
        return Err(failure(defects.join("; ")));
    }
    delivered_exactly_once(&database, incarnation, &allocated)?;
    Ok(())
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

/// The sampler's own credentials, so the sampling task owns no `Database`.
struct SamplerDatabase {
    metadata: CallMetadata,
    _token: Option<String>,
}

impl SamplerDatabase {
    async fn sample(
        &self,
        address: SocketAddr,
        stop: Arc<AtomicBool>,
        acknowledged: Arc<AtomicU64>,
    ) -> TestResult<Vec<(Instant, u64)>> {
        let mut client = connect(address).await?;
        let mut samples = Vec::new();
        let mut tick = tokio::time::interval(SAMPLE_PERIOD);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while !stop.load(Ordering::Acquire) {
            tick.tick().await;
            let emitted = acknowledged.load(Ordering::Acquire);
            let stats = rpc(
                "server statistics",
                client.stats(
                    v1::StatsRequest {
                        request_id: request_id()?,
                    },
                    &self.metadata,
                ),
            )
            .await?;
            let pending = stats
                .pending_outbox_deliveries
                .ok_or_else(|| failure("the server reports no pending delivery count"))?;
            samples.push((Instant::now(), emitted.saturating_sub(pending)));
        }
        Ok(samples)
    }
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

/// The emitter's pause between event-emitting commands in the paced shape
/// below, perf-surface's outbox variant at a 10 ms pause.
const EMITTER_PAUSE: Duration = Duration::from_millis(10);
/// Most commands, in parts per thousand, the census may find submitted
/// while a group of transition frames alone was syncing: 84 without the
/// hold and 26 to 29 with it in this shape on a debug build locally.
const BEHIND_TRANSITION_SYNC_PERMILLE: u64 = 45;
/// Ordered writers beside the emitter. Perf-surface measures one in a
/// release build; a debug daemon spends several milliseconds of CPU on each
/// command, so one writer seldom has a command in flight when a transition
/// group syncs, and four restore the release build's command cadence.
const HOLD_WRITERS: u64 = 4;

/// Ordered writers commit without pause beside an emitter that commits an
/// event every 10 ms. Without a hold each delivered event's claim and
/// success frames sync on their own and the next ordered command waits
/// behind that sync. Transition frames share the ordered writer's group sync
/// (`ADR-0418` decision 1): a group of transition frames alone waits up to
/// 2 ms for an active writer's next command and syncs
/// with it, so few commands wait behind one.
// req: EFF-002, CON-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordered_writer_seldom_waits_behind_a_transition_only_sync() -> TestResult<()> {
    // The database and its journal sit on a disk, whose syncs the census
    // measures; the sink's own commits stay off it, as in the sustained
    // case, so only the journal lane's syncs are measured.
    let mut database = Database::with_outbox_on_disk("transition-hold", Profile::Standard)?;
    database.spool_outbox_in_memory("transition-hold-spool")?;
    let daemon = database.spawn(None)?;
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
        "journaled-transitions: paced emitter, {emitted} events beside {ordered} ordered \
         writes: {frames:?}"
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
    let behind = field("commands_behind_transition_sync")?;
    if commands == 0 || behind.saturating_mul(1_000) > commands * BEHIND_TRANSITION_SYNC_PERMILLE {
        return Err(failure(format!(
            "{behind} of {commands} commands were submitted while a group of transition frames \
             alone was syncing; at most {BEHIND_TRANSITION_SYNC_PERMILLE} per thousand"
        )));
    }
    Ok(())
}

/// Every file under `root`, by relative path, with its bytes.
fn file_snapshot(root: &std::path::Path) -> TestResult<std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>> {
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
