//! Runs one variant and reports what a write cost under it.
//!
//! Read the byte figures at one client and the CPU figures under load. Group
//! size is not constant across variants -- one run grouped 7.8 documents per
//! commit on the baseline and 4.8 with a tokenized index -- and per-group
//! framing overhead spreads over however many documents a group happens to
//! carry, so a byte-per-document delta measured under concurrency mixes the
//! mechanism with the grouping. At one client every command is its own commit,
//! which removes the confound. Writer-busy microseconds per document are work
//! per document rather than per group, so they survive concurrency.
//!
//! Throughput alone would attribute poorly: the differences between these
//! variants are small relative to host noise, and a percent of throughput is
//! not evidence on a host whose run-to-run spread is several percent. The
//! daemon's own shutdown census reports bytes and stage times per command, and
//! those are deterministic for a fixed workload, so the census carries the
//! attribution and the wall clock is reported beside it as context.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use riffdb_client_rust::{ApplicationUuid, ApplicationValue};

use crate::daemon::Daemon;
use crate::session::{
    SessionError, admin_client, application_client, attempts, bearer, bootstrap_and_deploy,
    command, drain_projection, issue_command_capability, issue_statistics_capability,
    pending_outbox_deliveries, publish_document_input,
};

/// The outbox variant's daemon configuration: delivery to the durable local
/// spool beside the database.
pub const OUTBOX_CONFIGURATION: &str = "[maintenance.outbox]\nkind = \"durable_local\"\n";

/// The outbox variant's pause between event-emitting commands. At the
/// 2,000 ordered writes per second the gate asks for, each delivery's
/// admission then finds a suffix of about 400 transitions, past the
/// 256-transition bound a source drain may materialize under the writer
/// lease, so every delivery takes the in-place checkpoint path (ADR-0417
/// decision 9). `PERF_SURFACE_OUTBOX_PACE_MS` overrides it.
const OUTBOX_PACE: Duration = Duration::from_millis(200);

/// How often the outbox variant samples the pending delivery count.
const OUTBOX_SAMPLE: Duration = Duration::from_millis(10);

/// The outbox variant's delivery figures, over the timed window.
#[derive(Clone, Debug)]
pub struct OutboxDelivery {
    /// Event-emitting commands committed in the window.
    pub events: u64,
    /// Of those, events delivered before the window closed.
    pub delivered_in_window: u64,
    /// Largest commit-to-delivery lag, at the sampling resolution.
    pub max_lag: Duration,
    /// 99th percentile commit-to-delivery lag.
    pub p99_lag: Duration,
    /// Events whose delivery took more than one second.
    pub lags_over_one_second: u64,
    /// Time after the window until nothing was pending.
    pub idle_after: Duration,
}

/// What one variant cost.
#[derive(Clone, Debug)]
pub struct VariantMeasurement {
    /// Variant name, matching [`crate::variants`].
    pub name: String,
    /// Documents published.
    pub documents: u64,
    /// Concurrent publishers. Group commit barely engages at one, so a single
    /// client measures per-command cost in isolation rather than under load.
    pub concurrency: usize,
    /// Wall time for the publish phase only, excluding setup and seeding.
    pub elapsed: Duration,
    /// Wall time of bootstrap and the first contract deploy on the fresh
    /// database. Spare-extent preparation at open used to land here
    /// (ADR-0317 Amendment 1); it is reported so a regression shows.
    pub first_deploy: Duration,
    /// Wall time of the fresh database's whole lifecycle: open, bootstrap,
    /// first deploy, the writes and a clean close. A spare fill a clean close
    /// has to join lands here (ADR-0317 Amendment 2).
    pub lifecycle: Duration,
    /// Rotations that found no published spare extent and waited for one,
    /// from the daemon's journal spare census. Zero when the spare is
    /// prepared in time (ADR-0317 Amendment 1 item 5). `None` only for a
    /// daemon that predates the census, so an A/B against an older binary
    /// still runs; it is never read as zero.
    pub rotation_waits: Option<u64>,
    /// Journal rotations, by fullness or reanchor, from the journal spare
    /// census, so a zero `rotation_waits` is read beside the number of
    /// rotations it covers (ADR-0417). Against a daemon that predates
    /// in-place checkpoints, every asynchronous checkpoint start rotated, so
    /// the writer checkpoint census's start count is read instead.
    pub rotations: Option<u64>,
    /// In-place checkpoints an outbox or other source admission started,
    /// from the journal spare census. `None` for a daemon without them.
    pub in_place_on_demand: Option<u64>,
    /// Admissions that found the extent full while a checkpoint owned the
    /// slot and waited for it off the writer lease before the rotation
    /// (ADR-0417 decisions 3 and 6), from the journal spare census. `None`
    /// for a daemon that does not report them.
    pub checkpoint_rotation_waits: Option<u64>,
    /// Outbox or consumer transitions that drained the journal suffix or
    /// committed directly (the gate_wait, engine_open, begin_held and
    /// commit_finish counts of the last outbox native stage census), which
    /// ADR-0418 requires to be zero. `None` when no census was emitted.
    pub outbox_drains: Option<u64>,
    /// Event-emitting commands the paced emitter committed in the window, for
    /// the outbox and emitting variants; `None` without an emitter.
    pub emitted: Option<u64>,
    /// The last `riffdb-outbox-transition-frames-v1` census line, as emitted:
    /// outbox frames by kind, their transitions, and their writer-lease and
    /// wait microseconds. `None` when the daemon emitted none.
    pub frame_census: Option<String>,
    /// Median and 99th percentile latency of the timed writes.
    pub write_p50: Duration,
    /// See [`Self::write_p50`].
    pub write_p99: Duration,
    /// The slowest timed write: an admission that waited, for a rotation or
    /// anything else, shows here.
    pub write_max: Duration,
    /// Delivery figures of the outbox variant; `None` for the others.
    pub outbox: Option<OutboxDelivery>,
    /// Wall time spent waiting for the projection to reach the authoritative
    /// head after the publish phase. Zero for a variant that declares none.
    /// Reported rather than folded into `elapsed`, so a throughput figure and
    /// the lag behind it stay separable.
    pub drain: Duration,
    /// Commands the writer committed, from the shutdown census.
    pub committed_commands: u64,
    /// Total command frame bytes the writer wrote.
    pub frame_bytes: u64,
    /// Total command segment bytes the writer staged.
    pub segment_bytes: u64,
    /// Microseconds the writer thread was busy during the publish phase only:
    /// the difference of two reads of its busy counter taken at the start and
    /// end of the timed window. Deploy, seeding, and journal preparation at
    /// open are excluded, so dividing by `documents` is a per-document cost.
    pub writer_busy_us: u64,
    /// Total group-commit microseconds.
    pub commit_us: u64,
    /// Total final-apply microseconds. Projection maintenance lands here
    /// rather than in the command frame, which is why bytes alone do not
    /// attribute it.
    pub final_apply_us: u64,
    /// Census lines the daemon emitted as it closed, retained so a diagnostic
    /// run can read stage attribution without re-running the workload.
    pub stdout_tail: Vec<String>,
}

impl VariantMeasurement {
    /// Published documents per second over the publish phase.
    #[must_use]
    pub fn documents_per_second(&self) -> f64 {
        let seconds = self.elapsed.as_secs_f64();
        if seconds <= 0.0 {
            return 0.0;
        }
        self.documents as f64 / seconds
    }

    /// Documents per committed group.
    ///
    /// Reported because it is the reason every other figure is normalised per
    /// document rather than per commit: group size is not constant across
    /// variants, so a per-commit figure compares different amounts of work.
    #[must_use]
    pub fn documents_per_commit(&self) -> f64 {
        if self.committed_commands == 0 {
            return 0.0;
        }
        self.documents as f64 / self.committed_commands as f64
    }

    /// Frame bytes per published document.
    #[must_use]
    pub fn frame_bytes_per_document(&self) -> f64 {
        self.per_document(self.frame_bytes)
    }

    /// Segment bytes per published document.
    #[must_use]
    pub fn segment_bytes_per_document(&self) -> f64 {
        self.per_document(self.segment_bytes)
    }

    /// Writer-busy microseconds per published document. Measured inside the
    /// server, so it excludes client and transport noise that dominates wall
    /// clock on a host running anything else.
    #[must_use]
    pub fn writer_busy_us_per_document(&self) -> f64 {
        self.per_document(self.writer_busy_us)
    }

    /// Group-commit microseconds per published document.
    #[must_use]
    pub fn commit_us_per_document(&self) -> f64 {
        self.per_document(self.commit_us)
    }

    /// Final-apply microseconds per published document.
    #[must_use]
    pub fn final_apply_us_per_document(&self) -> f64 {
        self.per_document(self.final_apply_us)
    }

    /// Normalises by documents published, never by committed groups.
    ///
    /// Group size varies between variants -- one run produced 101 commits for
    /// 400 documents on the baseline and 60 for the same 400 with a projection
    /// -- so dividing by commits reports a mechanism that packs more documents
    /// per group as though it cost more per unit of work. Documents published
    /// is fixed by the caller and is the same for every variant.
    fn per_document(&self, total: u64) -> f64 {
        if self.documents == 0 {
            return 0.0;
        }
        total as f64 / self.documents as f64
    }
}

/// The dimension of the command's declared embedding input, when it has one.
fn declared_embedding_dimension(source: &str) -> Option<usize> {
    let rest = source.split("input embedding: vector<").nth(1)?;
    rest.split('>').next()?.trim().parse().ok()
}

/// Measures one variant: deploy, seed a workspace, publish `documents`, and
/// read the census the daemon emits as it closes.
///
/// The same document bodies are used for every variant so a difference between
/// two runs is the mechanism and not the payload.
pub async fn measure_variant(
    binary: &Path,
    run_dir: &Path,
    name: &str,
    source: &str,
    documents: u64,
    concurrency: usize,
) -> Result<VariantMeasurement, SessionError> {
    measure_variant_delivering(binary, run_dir, name, source, documents, concurrency, false).await
}

/// As [`measure_variant`]; with `outbox`, the outbox variant: the daemon
/// delivers to its durable local spool, the timed writers create workspaces,
/// which emit nothing, and one paced emitter publishes documents whose
/// events the outbox delivers beside them.
pub async fn measure_variant_delivering(
    binary: &Path,
    run_dir: &Path,
    name: &str,
    source: &str,
    documents: u64,
    concurrency: usize,
    outbox: bool,
) -> Result<VariantMeasurement, SessionError> {
    measure_variant_with(
        binary,
        run_dir,
        name,
        source,
        documents,
        concurrency,
        outbox,
        outbox,
        outbox,
    )
    .await
}

/// As [`measure_variant_delivering`], choosing each part of the outbox
/// variant's workload apart: with `ordered` the timed writers create
/// workspaces, which emit nothing; with `emit` one paced emitter publishes
/// documents and a sampler reads the pending delivery count; with `outbox`
/// the daemon delivers their events to its durable local spool. The emitting
/// variant (ordered and emit, no outbox) is the same build's no-outbox
/// comparison for the outbox variant (ADR-0418's perf gate); the ordered
/// variant runs the ordered writes alone.
#[allow(
    clippy::too_many_arguments,
    reason = "the measurement's inputs are independent and explicit"
)]
pub async fn measure_variant_with(
    binary: &Path,
    run_dir: &Path,
    name: &str,
    source: &str,
    documents: u64,
    concurrency: usize,
    ordered: bool,
    emit: bool,
    outbox: bool,
) -> Result<VariantMeasurement, SessionError> {
    let concurrency = concurrency.max(1);
    let opened = Instant::now();
    // `PERF_SURFACE_OUTBOX_DIRECTORY` places the durable local archive on
    // another device, so a diagnostic run can separate the sink's own syncs
    // from the database device's.
    let configuration = std::env::var("PERF_SURFACE_OUTBOX_DIRECTORY").map_or_else(
        |_| OUTBOX_CONFIGURATION.to_owned(),
        |directory| format!("{OUTBOX_CONFIGURATION}directory = {directory:?}\n"),
    );
    let daemon =
        Daemon::start_configured(binary, run_dir, outbox.then_some(configuration.as_str()))
            .map_err(|error| SessionError::Rpc(format!("daemon start: {error}")))?;
    let endpoint = daemon.endpoint();
    // The shutdown census lines on stderr are written after `shutdown`
    // consumes the handle, so keep the collector.
    let stderr = daemon.stderr_collector();

    let deploy_started = Instant::now();
    let bootstrap_token =
        bootstrap_and_deploy(&endpoint, &run_dir.join("bootstrap.credential"), source).await?;
    let first_deploy = deploy_started.elapsed();
    let runner = issue_command_capability(&endpoint, &bootstrap_token, source, &[]).await?;
    let metadata = bearer(&runner)?;
    let mut client = application_client(&endpoint).await?;

    let workspace = [0x11_u8; 16];
    let mut create = BTreeMap::new();
    create.insert(
        "idempotency_key".to_owned(),
        ApplicationValue::String("perf-surface-workspace".to_owned()),
    );
    create.insert(
        "workspace_id".to_owned(),
        ApplicationValue::Uuid(ApplicationUuid::from_bytes(workspace)),
    );
    create.insert(
        "name".to_owned(),
        ApplicationValue::String("perf surface".to_owned()),
    );
    client
        .execute_command(command("CreateWorkspace", create)?, attempts(), &metadata)
        .await
        .map_err(|error| SessionError::Rpc(format!("CreateWorkspace: {error:?}")))?;

    let title = "perf surface document title";
    let body = "lorem ipsum ".repeat(64);
    // The vector variant's command declares the embed inputs and the others do
    // not, so the input must match the contract actually deployed. Reading it
    // from the deployed source keeps the two from drifting apart: a variant
    // that gains the field gains the input in the same place.
    // The dimension is read rather than matched, so a contract that declares a
    // wider vector is sent a wider one. Matching the literal `vector<4>` would
    // silently stop sending an embedding at all if the dimension ever changed,
    // and the variant would measure as though it had no vector field.
    let embedding: Option<Vec<f32>> = declared_embedding_dimension(source).map(|dimension| {
        (0..dimension)
            .map(|index| 1.0 / (index + 2) as f32)
            .collect()
    });

    // Each publisher owns its own connection: sharing one would serialise the
    // clients on a single channel and measure the harness instead of the
    // server. The workspace is created once above and shared, so every
    // publisher contends on the same conflict key, which is what makes group
    // commit engage.
    let mut publishers = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        publishers.push(application_client(&endpoint).await?);
    }

    // Timed phase: publishes only. Setup above and shutdown below are excluded
    // so the figure is the cost of the writes rather than of the harness.
    let busy_before = daemon
        .writer_busy_us()
        .map_err(|error| SessionError::Rpc(format!("writer busy before: {error}")))?;
    // The outbox variant's ordered writers create workspaces, which emit
    // nothing; one paced emitter publishes documents, whose events the
    // outbox delivers, and a sampler reads the pending delivery count.
    let window_closed = Arc::new(AtomicBool::new(false));
    let emitted = Arc::new(AtomicU64::new(0));
    let outbox_tasks = if emit {
        let statistics = bearer(&issue_statistics_capability(&endpoint, &bootstrap_token).await?)?;
        let mut sampler_client = admin_client(&endpoint).await?;
        let mut emitter = application_client(&endpoint).await?;
        let pace = std::env::var("PERF_SURFACE_OUTBOX_PACE_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .map_or(OUTBOX_PACE, Duration::from_millis);
        let closed = Arc::clone(&window_closed);
        let count = Arc::clone(&emitted);
        let metadata = metadata.clone();
        let body = body.clone();
        let embedding = embedding.clone();
        let emitter = tokio::spawn(async move {
            let mut committed = Vec::new();
            let mut index = 0_u64;
            while !closed.load(Ordering::Acquire) {
                tokio::time::sleep(pace).await;
                let mut document = [0_u8; 16];
                document[..8].copy_from_slice(&index.to_be_bytes());
                document[8] = 0xE7;
                let input = publish_document_input(
                    workspace,
                    document,
                    format!("emitted-{index}"),
                    title.to_owned(),
                    body.clone(),
                    body.len() as i64,
                    embedding.clone(),
                );
                emitter
                    .execute_command(command("PublishDocument", input)?, attempts(), &metadata)
                    .await
                    .map_err(|error| SessionError::Rpc(format!("emit {index}: {error:?}")))?;
                committed.push(Instant::now());
                count.fetch_add(1, Ordering::AcqRel);
                index += 1;
            }
            Ok::<_, SessionError>(committed)
        });
        let closed = Arc::clone(&window_closed);
        let count = Arc::clone(&emitted);
        let sampler = tokio::spawn(async move {
            // (instant, events delivered so far): emitted less pending.
            let mut samples = Vec::new();
            while !closed.load(Ordering::Acquire) {
                let before = count.load(Ordering::Acquire);
                let pending = pending_outbox_deliveries(&mut sampler_client, &statistics).await?;
                samples.push((Instant::now(), before.saturating_sub(pending)));
                tokio::time::sleep(OUTBOX_SAMPLE).await;
            }
            Ok::<_, SessionError>((samples, sampler_client, statistics))
        });
        Some((emitter, sampler))
    } else {
        None
    };

    let started = Instant::now();
    let mut tasks = Vec::with_capacity(concurrency);
    for (slot, mut publisher) in publishers.into_iter().enumerate() {
        let metadata = metadata.clone();
        let title = title.to_owned();
        let body = body.clone();
        let embedding = embedding.clone();
        let stride = u64::try_from(concurrency).unwrap_or(1);
        let start = u64::try_from(slot).unwrap_or(0);
        tasks.push(tokio::spawn(async move {
            let mut index = start;
            let mut latencies = Vec::new();
            while index < documents {
                if ordered {
                    let mut created = [0_u8; 16];
                    created[..8].copy_from_slice(&index.to_be_bytes());
                    created[8] = 0x0B;
                    let mut input = BTreeMap::new();
                    input.insert(
                        "idempotency_key".to_owned(),
                        ApplicationValue::String(format!("workspace-{index}")),
                    );
                    input.insert(
                        "workspace_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_bytes(created)),
                    );
                    input.insert(
                        "name".to_owned(),
                        ApplicationValue::String("ordered".to_owned()),
                    );
                    let sent = Instant::now();
                    publisher
                        .execute_command(command("CreateWorkspace", input)?, attempts(), &metadata)
                        .await
                        .map_err(|error| {
                            SessionError::Rpc(format!("CreateWorkspace {index}: {error:?}"))
                        })?;
                    latencies.push(sent.elapsed());
                    index += stride;
                    continue;
                }
                let mut document = [0_u8; 16];
                document[..8].copy_from_slice(&index.to_be_bytes());
                document[8] = 0x5A;
                let input = publish_document_input(
                    workspace,
                    document,
                    format!("document-{index}"),
                    title.clone(),
                    body.clone(),
                    body.len() as i64,
                    embedding.clone(),
                );
                let sent = Instant::now();
                publisher
                    .execute_command(command("PublishDocument", input)?, attempts(), &metadata)
                    .await
                    .map_err(|error| {
                        SessionError::Rpc(format!("PublishDocument {index}: {error:?}"))
                    })?;
                latencies.push(sent.elapsed());
                index += stride;
            }
            Ok::<Vec<Duration>, SessionError>(latencies)
        }));
    }
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(
            task.await
                .map_err(|error| SessionError::Rpc(format!("publisher panicked: {error}")))??,
        );
    }
    let elapsed = started.elapsed();
    window_closed.store(true, Ordering::Release);
    latencies.sort_unstable();
    let percentile = |fraction: f64| -> Duration {
        if latencies.is_empty() {
            return Duration::ZERO;
        }
        let rank = ((latencies.len() as f64 * fraction).ceil() as usize).clamp(1, latencies.len());
        latencies[rank - 1]
    };
    let (write_p50, write_p99, write_max) = (percentile(0.50), percentile(0.99), percentile(1.0));
    let mut emitted_events = None;
    let outbox = match outbox_tasks {
        Some((emitter, sampler)) => {
            let committed = emitter
                .await
                .map_err(|error| SessionError::Rpc(format!("emitter panicked: {error}")))??;
            emitted_events = Some(committed.len() as u64);
            let (samples, mut client, statistics) = sampler
                .await
                .map_err(|error| SessionError::Rpc(format!("sampler panicked: {error}")))??;
            if !outbox {
                // The emitting variant: the same emitter and sampler, nothing
                // delivered, so there is no backlog to wait out.
                None
            } else {
                let window_end = started + elapsed;
                let idle_started = Instant::now();
                let idle_deadline = idle_started + Duration::from_secs(120);
                let mut tail = Vec::new();
                loop {
                    let pending = pending_outbox_deliveries(&mut client, &statistics).await?;
                    let now = Instant::now();
                    tail.push((now, (committed.len() as u64).saturating_sub(pending)));
                    if pending == 0 {
                        break;
                    }
                    if now > idle_deadline {
                        return Err(SessionError::Rpc(format!(
                            "the outbox kept {pending} deliveries pending"
                        )));
                    }
                    tokio::time::sleep(OUTBOX_SAMPLE).await;
                }
                let idle_after = idle_started.elapsed();
                let samples = samples.into_iter().chain(tail).collect::<Vec<_>>();
                Some(outbox_delivery(
                    &committed, &samples, window_end, idle_after,
                ))
            }
        }
        None => None,
    };
    // A unit's busy time is counted when the unit completes, which can trail
    // its last acknowledgement slightly; at most one group lands outside the
    // window, against the thousands of documents a run publishes.
    let busy_after = daemon
        .writer_busy_us()
        .map_err(|error| SessionError::Rpc(format!("writer busy after: {error}")))?;
    let writer_busy_us = busy_after.checked_sub(busy_before).ok_or_else(|| {
        SessionError::Rpc(format!(
            "writer busy counter went backwards: {busy_before} then {busy_after}"
        ))
    })?;

    // Wait for the projection to consume what was just written, and charge that
    // wait separately rather than folding it into `elapsed`.
    //
    // OBL-0240-3 asks whether declaring a projection costs *write throughput*.
    // Folding catch-up into the timed phase would charge the projection arm for
    // asynchronous work that, if the decoupling is real, never blocked a write
    // — and would report a cost the obligation is not about. Keeping them apart
    // means the obligation needs both: throughput within the host's spread, and
    // a drain that actually completes. An arm that posts a fast figure by
    // falling behind shows up in the second number rather than hiding in the
    // first. Without it the projection arm can post a faster figure
    // by falling behind: the writes are accepted, the apply is not done, and
    // the comparison OBL-0240-3 makes becomes a comparison of how much work
    // each arm skipped. A variant that declares no projection has nothing to
    // drain and reports zero.
    let drain = if source.contains("projection PublishedBytesDaily") {
        drain_projection(
            &endpoint,
            &runner,
            // The perf-surface contract declares exactly one projection, so it
            // is the first identifier the compiler assigns.
            1,
            Duration::from_secs(120),
        )
        .await?
    } else {
        Duration::ZERO
    };

    let stdout = daemon
        .shutdown()
        .map_err(|error| SessionError::Rpc(format!("shutdown: {error}")))?;
    let lifecycle = opened.elapsed();
    let census = parse_frame_census(&stdout)
        .ok_or_else(|| SessionError::Rpc("shutdown emitted no writer frame census".to_owned()))?;

    let evidence = parse_writer_evidence(&stdout)
        .ok_or_else(|| SessionError::Rpc("shutdown emitted no writer evidence".to_owned()))?;
    let stderr = stderr.lock().map(|lines| lines.clone()).unwrap_or_default();
    let rotation_waits = parse_rotation_waits(&stderr);
    let rotations = parse_rotations(&stderr).or_else(|| parse_checkpoint_starts(&stdout));
    let in_place_on_demand = parse_spare_census_field(&stderr, "in_place_on_demand");
    let checkpoint_rotation_waits = parse_spare_census_field(&stderr, "checkpoint_rotation_waits");
    let outbox_drains = parse_outbox_drains(stderr.iter().chain(stdout.iter()));
    let frame_census = stderr.iter().chain(stdout.iter()).rev().find_map(|line| {
        line.find("riffdb-outbox-transition-frames-v1\t")
            .map(|start| line[start..].trim_end_matches(['"', '}']).to_owned())
    });

    Ok(VariantMeasurement {
        name: name.to_owned(),
        drain,
        documents,
        concurrency,
        elapsed,
        first_deploy,
        lifecycle,
        rotation_waits,
        rotations,
        in_place_on_demand,
        checkpoint_rotation_waits,
        outbox_drains,
        emitted: emitted_events,
        frame_census,
        write_p50,
        write_p99,
        write_max,
        outbox,
        committed_commands: census.0,
        frame_bytes: census.1,
        segment_bytes: census.2,
        writer_busy_us,
        commit_us: evidence.0,
        final_apply_us: evidence.1,
        stdout_tail: stdout
            .iter()
            .filter(|line| line.starts_with("riffdb-"))
            .cloned()
            .collect(),
    })
}

/// Each event's commit-to-delivery lag: event `i` (from 1) is delivered at
/// the first sample whose delivered count reaches `i`.
fn outbox_delivery(
    committed: &[Instant],
    samples: &[(Instant, u64)],
    window_end: Instant,
    idle_after: Duration,
) -> OutboxDelivery {
    let mut lags = Vec::with_capacity(committed.len());
    let mut next = 0;
    for (ordinal, commit) in committed.iter().enumerate() {
        let wanted = ordinal as u64 + 1;
        while next < samples.len() && samples[next].1 < wanted {
            next += 1;
        }
        let delivered = samples
            .get(next)
            .map_or(window_end + idle_after, |(at, _)| *at);
        lags.push(delivered.saturating_duration_since(*commit));
    }
    let delivered_in_window = samples
        .iter()
        .filter(|(at, _)| *at <= window_end)
        .map(|(_, delivered)| *delivered)
        .max()
        .unwrap_or(0);
    let lags_over_one_second = lags
        .iter()
        .filter(|lag| **lag > Duration::from_secs(1))
        .count() as u64;
    let max_lag = lags.iter().copied().max().unwrap_or_default();
    lags.sort_unstable();
    let p99_lag = if lags.is_empty() {
        Duration::ZERO
    } else {
        lags[((lags.len() as f64 * 0.99).ceil() as usize).clamp(1, lags.len()) - 1]
    };
    OutboxDelivery {
        events: committed.len() as u64,
        delivered_in_window,
        max_lag,
        p99_lag,
        lags_over_one_second,
        idle_after,
    }
}

/// Reads one numeric field of the journal spare census on stderr.
/// The outbox native stages that drain the journal suffix or commit a
/// transition directly (ADR-0418).
const DRAIN_STAGES: [&str; 4] = ["gate_wait", "engine_open", "begin_held", "commit_finish"];

/// Sums the drain stage counts of the last outbox native stage census.
fn parse_outbox_drains<'a>(lines: impl Iterator<Item = &'a String>) -> Option<u64> {
    let line = lines
        .filter_map(|line| {
            line.find("riffdb-outbox-native-stages-v1\t")
                .map(|start| &line[start..])
        })
        .last()?;
    let mut drains = 0_u64;
    for field in line.split('\t').skip(1) {
        let (label, values) = field.split_once('=')?;
        if DRAIN_STAGES.contains(&label) {
            drains += values.split(',').next()?.trim().parse::<u64>().ok()?;
        }
    }
    Some(drains)
}

fn parse_spare_census_field(stderr: &[String], name: &str) -> Option<u64> {
    stderr
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("riffdb-journal-spare-census-v1\t"))?
        .split('\t')
        .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))?
        .parse()
        .ok()
}

/// Reads (commands, frame bytes, segment bytes) from the writer frame census.
///
/// The census is a comma-separated counter vector; the harness reads only the
/// leading fields it understands and refuses a shorter line rather than
/// guessing, so a census format change fails the run instead of silently
/// producing zeros.
fn parse_frame_census(stdout: &[String]) -> Option<(u64, u64, u64)> {
    let line = stdout
        .iter()
        .find(|line| line.starts_with("riffdb-writer-frame-census-v1"))?;
    let values: Vec<u64> = line
        .split('\t')
        .nth(1)?
        .split(',')
        .map(|value| value.trim().parse().unwrap_or_default())
        .collect();
    if values.len() < 6 {
        return None;
    }
    Some((values[0], values[2], values[4]))
}

/// Reads the rotation-wait count from the journal spare census on stderr.
/// `None` when the daemon emitted no census, never zero.
fn parse_rotation_waits(stderr: &[String]) -> Option<u64> {
    stderr
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("riffdb-journal-spare-census-v1\t"))?
        .split('\t')
        .find_map(|field| field.strip_prefix("rotation_waits="))?
        .parse()
        .ok()
}

/// Reads the journal rotations, by fullness and by reanchor, from the
/// journal spare census on stderr. `None` for a census without them.
fn parse_rotations(stderr: &[String]) -> Option<u64> {
    let census = stderr
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("riffdb-journal-spare-census-v1\t"))?;
    let field = |name: &str| -> Option<u64> {
        census
            .split('\t')
            .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))?
            .parse()
            .ok()
    };
    Some(field("rotations_fullness")? + field("rotations_reanchor")?)
}

/// Reads the asynchronous checkpoint start count, the first field of the
/// writer checkpoint census.
fn parse_checkpoint_starts(stdout: &[String]) -> Option<u64> {
    stdout
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("riffdb-writer-checkpoint-census-v1\t"))?
        .split(',')
        .next()?
        .trim()
        .parse()
        .ok()
}

/// Reads (commit us, final apply us) from the writer evidence.
///
/// The line is `name\tkey=value;...\tname:count:sum:buckets;...`. Only the
/// sums are read; a missing field fails the run rather than reporting zero,
/// because a zero here would look like a mechanism that costs nothing. Its
/// `busy_us` is the writer's lifetime total, setup included, so writer busy is
/// read from the metrics endpoint around the timed phase instead; the field is
/// still required here, so a census format change fails the run.
fn parse_writer_evidence(stdout: &[String]) -> Option<(u64, u64)> {
    let line = stdout
        .iter()
        .find(|line| line.starts_with("riffdb-writer-evidence-v1"))?;
    let mut fields = line.split('\t').skip(1);
    let counters = fields.next()?;
    let histograms = fields.next()?;

    counters
        .split(';')
        .find_map(|entry| entry.strip_prefix("busy_us="))
        .and_then(|value| value.parse::<u64>().ok())?;

    let sum_of = |name: &str| -> Option<u64> {
        histograms
            .split(';')
            .find(|entry| entry.starts_with(&format!("{name}:")))
            .and_then(|entry| entry.split(':').nth(2))
            .and_then(|value| value.parse().ok())
    };

    Some((sum_of("commit_us")?, sum_of("final_apply_us")?))
}
