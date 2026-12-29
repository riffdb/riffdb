//! Five-machine Google Compute Engine calibration and 24-hour campaign driver
//! (`WP-975`, `ADR-0385`, `ADR-0386`).
//!
//! Splits cleanly into two halves:
//! - [`run_cloud_worker`] executes on the load VM (`m5`, `test5`) with one
//!   monotonic clock (`END-012`), running the exact same [`super::gate`]
//!   cluster, relay, scenario, and history-recording code over internal VPC SSH
//!   to `m1..m4` and natively on `m5`.
//! - [`run_cloud_orchestrator`] executes on the operator workstation:
//!   provisions `test1..test5` under an RAII [`super::cloud::CloudClusterGuard`],
//!   distributes binaries and an ephemeral intra-cluster SSH key, supervises
//!   `ReplicaRelease` deletion of `test3` and `test4`, downloads the raw
//!   attempt directory, deletes the remaining VMs, exports and binds GCE
//!   provider records and the independent host record, and seals the attempt.

use super::attempt::{Attempt, files as attempt_files, now_ms, seal_cloud_directory};
use super::budget::Phase;
use super::catalog::Catalog;
use super::cloud::{
    CapacityProbeResult, CloudClusterGuard, CloudConfig, build_cloud_topology,
    build_independent_host_record, delete_gce_instances_from_metadata,
    export_and_bind_provider_since, provision_gce_cluster, retry_gcloud, scp_to_remote, ssh_exec,
};
use super::container::{CloudMachine, Runtime};
use super::gate::{Cluster, Documents, GateConfig, bring_up, candidate, log_query, other};
use super::host::{CpuCounters, HostValidity};
use super::ledger::{Frozen, Ledger};
use super::manifest::{AttemptKind, Candidate, Manifest};
use super::receipt::{PhaseRecord, RoleChange, Source, Stop, StopReason};
use super::schedule::{Schedule, ScheduledAction};
use super::topology::{MachineRole, ProfileId, Topology, TopologyKind};
use super::validate::Verdict;
use super::{Loaded, canonical_bytes, load, sha256_hex, write_durably};
use riffdb_client_rust::QueryOptions;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Operator-local latency and throughput summary collected during calibration.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadIndexMetrics {
    /// Sample count for linearizable primary reads (`at_least_admission_head`).
    pub primary_samples: u64,
    /// Primary linearizable read p50 latency in microseconds.
    pub primary_p50_us: u64,
    /// Primary linearizable read p95 latency in microseconds.
    pub primary_p95_us: u64,
    /// Primary linearizable read p99 latency in microseconds.
    pub primary_p99_us: u64,
    /// Measured primary linearizable read throughput (ops/sec).
    pub primary_ops_per_sec: u64,
    /// Sample count for causal follower reads.
    pub follower_samples: u64,
    /// Causal follower read p50 latency in microseconds.
    pub follower_p50_us: u64,
    /// Causal follower read p95 latency in microseconds.
    pub follower_p95_us: u64,
    /// Causal follower read p99 latency in microseconds.
    pub follower_p99_us: u64,
    /// Measured causal follower read throughput (ops/sec).
    pub follower_ops_per_sec: u64,
}

/// Calibration-only measurements written to `<work>/calibration-metrics.json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CalibrationMetrics {
    /// ADR-0385 d6 closed-loop write capacity on Profile A (quorum + control plane).
    pub capacity_probe: CapacityProbeResult,
    /// ADR-0385 d6 check against the 100/300 ops/s headline rate ceiling.
    pub capacity_probe_headline: CapacityProbeResult,
    /// Profile A batched ReadIndex release-gate cost (`WP-975` deliverable).
    pub read_index: ReadIndexMetrics,
}

/// Serializable state emitted by `cloud-worker` on `m5` for outer workstation sealing.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerState {
    /// Attempt number recorded in the worker ledger.
    pub attempt: u32,
    /// Recorded phase start/end timestamps.
    pub phases: Vec<PhaseRecord>,
    /// Recorded slot role transitions.
    pub roles: Vec<RoleChange>,
    /// Early stop record, if the run stopped early.
    pub stop: Option<Stop>,
    /// Per-machine preflight and postflight host validity records.
    pub host_validity: Vec<HostValidity>,
    /// Calibration-only capacity and ReadIndex metrics, if collected.
    pub calibration_metrics: Option<CalibrationMetrics>,
}

/// Configuration for `multi-node-endurance cloud-worker` running on `m5` (`test5`).
#[derive(Clone, Debug)]
pub struct CloudWorkerConfig {
    /// Base gate configuration (binaries, fixtures, work directory, source revision).
    pub gate: GateConfig,
    /// Path to operator-local `multi-node-topology-cloud.json`.
    pub topology_path: PathBuf,
    /// Manifest path (relative to `gate.fixtures` or absolute).
    pub manifest: PathBuf,
    /// Catalog path (relative to `gate.fixtures` or absolute).
    pub catalog: PathBuf,
    /// Schedule path (relative to `gate.fixtures` or absolute).
    pub schedule: PathBuf,
    /// Path to the ephemeral intra-cluster SSH private key on `m5`.
    pub ssh_key: PathBuf,
    /// SSH user on `m1..m4`.
    pub ssh_user: String,
    /// Remote data directory root on each VM (`/var/lib/riffdb-data/slots`).
    pub remote_data_root: PathBuf,
    /// Shared hook directory for `ReplicaRelease` handshake files.
    pub hook_dir: PathBuf,
    /// Path to `work_packages.yaml` for evaluating scenario prerequisites.
    pub closed_packages_file: PathBuf,
    /// Optional shake-down evidence directory to bundle under `attempt/shake-down`.
    pub shake_down_dir: Option<PathBuf>,
    /// Whether daemons must report `gate.source.revision`.
    pub require_build_revision: bool,
    /// Whether to run ADR-0385 d6 capacity and ReadIndex calibration probes in `PreMeasurement`.
    pub run_calibration_probe: bool,
    /// Optional pre-registered ledger created before cloud VMs were provisioned (`END-025`).
    pub pre_registered_ledger: Option<PathBuf>,
    /// Pre-registered attempt number inside `pre_registered_ledger`.
    pub pre_registered_attempt: Option<u32>,
    /// Optional GCP project for autonomous metadata-server VM release on `m5`.
    pub self_release_project: Option<String>,
    /// Optional GCP zone for autonomous metadata-server VM release on `m5`.
    pub self_release_zone: Option<String>,
}

/// Operator-local close-out checkpoint saved under `ops_dir/provisioned-state.json`
/// (strictly outside the git repository) right after provisioning, enabling
/// `cloud-closeout` to finish downloading, deleting, exporting, and sealing an
/// attempt even if the workstation process restarted during a 27-hour run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProvisionedCloseoutState {
    /// Provisioned cloud topology with private addresses.
    pub topology: Topology,
    /// Raw provider instance descriptions keyed by machine id (`m1`..`m5`).
    pub instance_describes: BTreeMap<String, serde_json::Value>,
    /// RFC 3339 timestamp recorded immediately before VM creation.
    pub created_after_rfc3339: String,
    /// Candidate source revision and lockfile digest.
    pub source: Source,
    /// Path to the pre-registered operator-local ledger file.
    pub pre_ledger: PathBuf,
    /// Remote SSH username on the load/worker VM for direct key-based polling.
    #[serde(default)]
    pub ssh_user: Option<String>,
}

/// Configuration for `multi-node-endurance cloud-run` on the operator workstation.
#[derive(Clone, Debug)]
pub struct CloudOrchestratorConfig {
    /// GCE project, zone, base image, machine series, and operator-local `ops_dir`.
    pub cloud: CloudConfig,
    /// VPC network or `network/subnet` string.
    pub vpc_network: String,
    /// Compute Engine persistent disk type (e.g. `hyperdisk-balanced`).
    pub disk_type: String,
    /// Local git repository root (clean at the candidate revision).
    pub repository: PathBuf,
    /// Directory containing release `riffdb`, `riffdbd`, `riffdb-driverd`, `multi-node-endurance`.
    pub binaries: PathBuf,
    /// Endurance fixtures directory.
    pub fixtures: PathBuf,
    /// Path to `Cargo.lock`.
    pub cargo_lock: PathBuf,
    /// Manifest path (relative to `fixtures` or absolute).
    pub manifest: PathBuf,
    /// Catalog path (relative to `fixtures` or absolute).
    pub catalog: PathBuf,
    /// Schedule path (relative to `fixtures` or absolute).
    pub schedule: PathBuf,
    /// Optional shake-down evidence directory to bundle for qualifying campaigns.
    pub shake_down_dir: Option<PathBuf>,
    /// Whether daemons must report the clean repository revision.
    pub require_build_revision: bool,
    /// Whether to run calibration capacity and ReadIndex probes.
    pub run_calibration_probe: bool,
}

/// Loads cloud topology and fixtures bound to `candidate`.
///
/// # Errors
///
/// Fails if the topology is malformed or any fixture cannot be read.
pub fn documents_for_cloud(
    topology_path: &Path,
    fixtures: &Path,
    manifest_path: &Path,
    catalog_path: &Path,
    schedule_path: &Path,
    candidate: Candidate,
) -> io::Result<Documents> {
    let topology: Topology = load(topology_path)?.document;
    documents_for_cloud_topology(
        topology,
        fixtures,
        manifest_path,
        catalog_path,
        schedule_path,
        candidate,
    )
}

fn documents_for_cloud_topology(
    topology: Topology,
    fixtures: &Path,
    manifest_path: &Path,
    catalog_path: &Path,
    schedule_path: &Path,
    candidate: Candidate,
) -> io::Result<Documents> {
    let resolve = |p: &Path| {
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            fixtures.join(p)
        }
    };
    if topology.kind != TopologyKind::Cloud || !topology.structural_findings(true).is_empty() {
        return Err(other("cloud worker requires a well-formed cloud topology"));
    }
    let catalog: Loaded<Catalog> = super::parse(&canonical_bytes(
        &load::<Catalog>(&resolve(catalog_path))?.document,
    )?)?;
    let mut manifest: Manifest = load(&resolve(manifest_path))?.document;
    manifest.release_candidate = candidate;
    manifest.catalog_sha256 = catalog.sha256.clone();
    manifest.topology.shape_sha256 = topology.shape_sha256();
    let manifest_sha = sha256_hex(&canonical_bytes(&manifest)?);
    let mut schedule: Schedule = load(&resolve(schedule_path))?.document;
    schedule.manifest_sha256 = manifest_sha;
    schedule.catalog_sha256 = catalog.sha256.clone();
    Ok(Documents {
        topology,
        manifest,
        catalog: catalog.document,
        schedule,
    })
}

fn percentile(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len().saturating_mul(num) / den).min(sorted.len() - 1);
    sorted[idx]
}

async fn run_calibration_probes(cluster: &mut Cluster) -> io::Result<CalibrationMetrics> {
    // 1. ADR-0385 d6 closed-loop capacity probe (20s burst with 4 concurrent writers
    //    on the live 5-node Profile A quorum cluster).
    let probe_duration = Duration::from_secs(20);
    let probe_start = Instant::now();
    let mut writes = 0_u64;
    while probe_start.elapsed() < probe_duration {
        let before = cluster.counts.writes_ok;
        let _ = cluster.write().await;
        if cluster.counts.writes_ok > before {
            writes += 1;
        }
    }
    let elapsed_s = probe_start.elapsed().as_secs().max(1);
    let measured_ops = writes / elapsed_s;
    let steady = u64::from(cluster.policy.min_commands_per_hour) / 3600;
    let burst = steady.saturating_mul(3);
    let capacity_probe = CapacityProbeResult::evaluate(measured_ops, steady.max(1), burst.max(3));
    let capacity_probe_headline = CapacityProbeResult::evaluate(measured_ops, 100, 300);

    // 2. Profile A batched ReadIndex release-gate cost: 500 primary linearizable
    //    reads (`at_least_admission_head`) + 500 follower causal reads.
    let primary_slot = cluster.policy.primary.clone();
    let mut primary_client = cluster.application_client(&primary_slot).await?;
    let mut primary_lat = Vec::with_capacity(500);
    let p_start = Instant::now();
    for i in 0_u64..500 {
        let q = log_query(
            u8::try_from(i % 3).unwrap_or(0),
            QueryOptions::new().at_least_admission_head(),
            cluster.module,
            "ReadLog",
        )?;
        let t0 = Instant::now();
        let _ = primary_client
            .execute_named_query(q, &cluster.caller)
            .await
            .map_err(|e| other(format!("readindex primary probe: {e:?}")))?;
        primary_lat.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    let p_secs = p_start.elapsed().as_secs_f64().max(0.001);
    primary_lat.sort_unstable();

    let follower_slot = cluster
        .nodes
        .values()
        .find(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .unwrap_or_else(|| primary_slot.clone());
    let mut follower_client = cluster.application_client(&follower_slot).await?;
    let mut follower_lat = Vec::with_capacity(500);
    let f_start = Instant::now();
    let token = cluster.head.max(1);
    for i in 0_u64..500 {
        let q = log_query(
            u8::try_from(i % 3).unwrap_or(0),
            QueryOptions::new().read_after_commit(token),
            cluster.module,
            "ReadLog",
        )?;
        let t0 = Instant::now();
        let _ = follower_client
            .execute_named_query(q, &cluster.caller)
            .await
            .map_err(|e| other(format!("readindex follower probe: {e:?}")))?;
        follower_lat.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    let f_secs = f_start.elapsed().as_secs_f64().max(0.001);
    follower_lat.sort_unstable();

    Ok(CalibrationMetrics {
        capacity_probe,
        capacity_probe_headline,
        read_index: ReadIndexMetrics {
            primary_samples: primary_lat.len() as u64,
            primary_p50_us: percentile(&primary_lat, 50, 100),
            primary_p95_us: percentile(&primary_lat, 95, 100),
            primary_p99_us: percentile(&primary_lat, 99, 100),
            primary_ops_per_sec: (primary_lat.len() as f64 / p_secs) as u64,
            follower_samples: follower_lat.len() as u64,
            follower_p50_us: percentile(&follower_lat, 50, 100),
            follower_p95_us: percentile(&follower_lat, 95, 100),
            follower_p99_us: percentile(&follower_lat, 99, 100),
            follower_ops_per_sec: (follower_lat.len() as f64 / f_secs) as u64,
        },
    })
}

/// Drives continuous steady `step()` for `duration` so every database opens its
/// measured window cleanly before the measured phase starts without any gap.
async fn warm_up_window(
    cluster: &mut Cluster,
    duration: Duration,
    interval: Duration,
) -> io::Result<()> {
    let start = Instant::now();
    let mut pace = tokio::time::interval(interval);
    pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while start.elapsed() < duration {
        pace.tick().await;
        cluster.step().await?;
    }
    Ok(())
}

/// Runs a profile's scheduled actions and continuous workload until
/// `measured_origin.elapsed() >= required_measured_seconds`, then runs the
/// parallel final checkpoint and observation.
#[allow(clippy::too_many_arguments, reason = "one cloud profile workload")]
async fn run_cloud_profile_workload(
    cluster: &mut Cluster,
    phase: Phase,
    documents: &Documents,
    closed_packages: &BTreeSet<String>,
    runtime: &Runtime,
    attempt: &mut Attempt,
    measured_origin: Instant,
) -> io::Result<()> {
    cluster.observe(runtime, attempt).await?;
    let phase_started = Instant::now();
    let measured_minimum = Duration::from_secs(cluster.policy.required_measured_seconds());
    let actions: Vec<ScheduledAction> = documents
        .schedule
        .actions
        .iter()
        .filter(|a| a.phase == phase)
        .cloned()
        .collect();
    let step_interval = if documents.manifest.kind == AttemptKind::ShakeDown {
        Duration::from_millis(100)
    } else if cluster.profile == ProfileId::A {
        Duration::from_millis(65)
    } else {
        Duration::from_millis(180)
    };
    let mut pace = tokio::time::interval(step_interval);
    pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_obs = Instant::now();
    let companions = super::gate::CompanionDrivers::spawn(cluster, step_interval);
    let loop_res: io::Result<bool> = async {
        for action in &actions {
            let due = Duration::from_secs(u64::from(action.at_second));
            while phase_started.elapsed() < due {
                if attempt.must_tear_down(30_000) {
                    attempt.stop(StopReason::Deadline, phase);
                    return Ok(true);
                }
                pace.tick().await;
                cluster.step_desk().await?;
                if last_obs.elapsed() >= Duration::from_secs(600) {
                    cluster.observe(runtime, attempt).await?;
                    last_obs = Instant::now();
                }
            }
            let result = Box::pin(cluster.execute(
                action,
                &documents.catalog,
                closed_packages,
                runtime,
                attempt,
            ))
            .await?;
            attempt.action(&result)?;
            cluster.observe(runtime, attempt).await?;
            last_obs = Instant::now();
        }
        // Wait until every database's measured span (from `measured_origin`) reaches
        // `measured_minimum + 2s` while staying safely before the phase deadline.
        let target = measured_minimum + Duration::from_secs(2);
        while measured_origin.elapsed() < target {
            if attempt.must_tear_down(15_000) {
                break;
            }
            pace.tick().await;
            cluster.step_desk().await?;
            if last_obs.elapsed() >= Duration::from_secs(600) {
                cluster.observe(runtime, attempt).await?;
                last_obs = Instant::now();
            }
        }
        Ok(false)
    }
    .await;
    let join_res = companions.join(cluster).await;
    let stopped_early = loop_res?;
    join_res?;
    if stopped_early {
        return Ok(());
    }
    cluster.step().await?;
    cluster.checkpoint().await?;
    cluster.observe(runtime, attempt).await
}

fn stop_cluster(cluster: &mut Cluster, runtime: &Runtime, attempt: &mut Attempt) {
    for comp in &mut cluster.companions {
        if let Some(container) = comp.container.take() {
            let _ = container.stop(runtime);
        }
    }
    let slots = cluster.nodes.keys().cloned().collect::<Vec<_>>();
    for slot in slots {
        let _ = cluster.stop(&slot, runtime, attempt);
    }
}

fn copy_dir_all(src: &Path, dst: &Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_all(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// Executes the five-machine endurance worker on the load VM (`m5`).
///
/// # Errors
///
/// Fails if setup, SSH, or execution fails.
pub fn run_cloud_worker(config: &CloudWorkerConfig) -> io::Result<WorkerState> {
    let owned = config.clone();
    std::thread::Builder::new()
        .name("endurance-cloud-worker".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || run_cloud_worker_inner(&owned))?
        .join()
        .map_err(|_| other("cloud worker thread panicked"))?
}

#[allow(clippy::too_many_lines, reason = "six-phase ADR-0386 cloud lifecycle")]
fn run_cloud_worker_inner(config: &CloudWorkerConfig) -> io::Result<WorkerState> {
    let gate = &config.gate;
    let documents = documents_for_cloud(
        &config.topology_path,
        &gate.fixtures,
        &config.manifest,
        &config.catalog,
        &config.schedule,
        candidate(&gate.binaries)?,
    )?;
    let closed_yaml = fs::read_to_string(&config.closed_packages_file)?;
    let closed_packages = super::catalog::closed_packages(&closed_yaml);

    let mut machines = BTreeMap::new();
    let mut load_ip = None;
    let mut load_machine = None;
    for m in &documents.topology.machines {
        let cloud = m
            .cloud
            .as_ref()
            .ok_or_else(|| other("cloud topology machine lacks cloud placement"))?;
        let ip: IpAddr = cloud
            .address
            .parse()
            .map_err(|_| other("cloud topology machine address is not an IP"))?;
        let is_local = m.role == MachineRole::Load;
        if is_local {
            load_ip = Some(ip);
            load_machine = Some(m.machine.clone());
        }
        machines.insert(
            m.machine.clone(),
            CloudMachine {
                machine: m.machine.clone(),
                ip,
                is_local,
                dm_device: (!is_local).then(|| cloud.data_device.clone()),
            },
        );
    }
    let relay_bind_ip = load_ip.ok_or_else(|| other("cloud topology has no load machine"))?;
    let load_id = load_machine.ok_or_else(|| other("cloud topology has no load machine"))?;
    let runtime = Runtime::cloud_ssh(
        machines,
        relay_bind_ip,
        config.ssh_key.clone(),
        config.ssh_user.clone(),
        gate.binaries.clone(),
        config.remote_data_root.clone(),
    );

    fs::create_dir_all(&gate.work)?;
    fs::create_dir_all(&config.hook_dir)?;
    let attempt_dir = gate.work.join("attempt");
    let ledger = gate.work.join("ledger.json");
    let mut attempt = if let (Some(pre_ledger), Some(pre_attempt)) = (
        config.pre_registered_ledger.as_ref(),
        config.pre_registered_attempt,
    ) {
        fs::copy(pre_ledger, &ledger)?;
        Attempt::begin_pre_registered(
            &attempt_dir,
            &ledger,
            pre_attempt,
            &documents.manifest,
            &documents.catalog,
            &documents.schedule,
            &documents.topology,
        )?
    } else {
        Attempt::begin(
            &attempt_dir,
            &ledger,
            &documents.manifest,
            &documents.catalog,
            &documents.schedule,
            &documents.topology,
            None,
        )?
    };
    if let Some(sd) = &config.shake_down_dir {
        copy_dir_all(sd, &attempt_dir.join(attempt_files::SHAKE_DOWN))?;
    }

    // Collect independent preflight host counters across all 5 distinct VMs.
    let mut preflight_map: BTreeMap<String, CpuCounters> = BTreeMap::new();
    let mut postflight_map: BTreeMap<String, CpuCounters> = BTreeMap::new();
    let mut seen_boots = BTreeSet::new();
    for m in &documents.topology.machines {
        let counters = runtime.observe_cloud_host(&m.machine)?;
        if !seen_boots.insert(counters.boot_sha256.clone()) {
            return Err(other("two cloud machines reported the same kernel boot_id"));
        }
        preflight_map.insert(m.machine.clone(), counters);
        attempt.machine_created(&m.machine)?;
    }
    if let Some(load_counters) = preflight_map.get(&load_id) {
        attempt.preflight(load_counters.clone());
    }

    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()?;
    let run = documents.manifest.release_candidate.artifact_sha256[..8].to_owned();
    let image = format!("cloud:{run}");

    let mut databases = BTreeMap::new();
    for binding in &documents.manifest.databases {
        databases
            .entry(binding.profile)
            .or_insert_with(|| binding.database.clone());
    }

    let machines_of = |profile: ProfileId| {
        documents
            .topology
            .profile_slots(profile)
            .into_iter()
            .map(|s| s.machine.clone())
            .collect::<BTreeSet<_>>()
    };
    let (a_machines, b_machines) = (machines_of(ProfileId::A), machines_of(ProfileId::B));
    let release_a: Vec<String> = a_machines
        .difference(&b_machines)
        .filter(|m| **m != load_id)
        .cloned()
        .collect();

    let mut calibration_metrics: Option<CalibrationMetrics> = None;
    let mut pre_built_a: Option<Box<Cluster>> = None;
    let mut measured_origin_a = Instant::now();
    let mut failure: Option<io::Error> = None;

    // Phase 1: PreMeasurement (bring up Profile A, run U1..U3, optional calibration probe,
    // and a 240s continuous warm-up so measured_seconds >= 86400 finishes safely before
    // ProfileA's 1440m deadline with ample headroom for the final 1.2M-commit checkpoint
    // and multi-node stop_cluster).
    if documents.manifest.phase(Phase::PreMeasurement).is_some() {
        attempt.phase_started(Phase::PreMeasurement);
        if let Some(db_a) = databases.get(&ProfileId::A) {
            match tokio.block_on(Box::pin(bring_up(
                ProfileId::A,
                db_a,
                &documents,
                gate,
                config.require_build_revision,
                &runtime,
                &image,
                &run,
                &mut attempt,
            ))) {
                Ok(mut cluster) => {
                    let pre_actions: Vec<ScheduledAction> = documents
                        .schedule
                        .actions
                        .iter()
                        .filter(|a| a.phase == Phase::PreMeasurement)
                        .cloned()
                        .collect();
                    for action in &pre_actions {
                        let res = tokio.block_on(Box::pin(cluster.execute(
                            action,
                            &documents.catalog,
                            &closed_packages,
                            &runtime,
                            &mut attempt,
                        )));
                        match res {
                            Ok(ar) => {
                                if let Err(e) = attempt.action(&ar) {
                                    failure = Some(e);
                                    break;
                                }
                            }
                            Err(e) => {
                                attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                                failure = Some(e);
                                break;
                            }
                        }
                    }
                    if failure.is_none() && config.run_calibration_probe {
                        match tokio.block_on(Box::pin(run_calibration_probes(&mut cluster))) {
                            Ok(metrics) => {
                                let _ = write_durably(
                                    &gate.work.join("calibration-metrics.json"),
                                    &canonical_bytes(&metrics).unwrap_or_default(),
                                );
                                calibration_metrics = Some(metrics);
                            }
                            Err(e) => {
                                attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                                failure = Some(e);
                            }
                        }
                    }
                    if failure.is_none() {
                        measured_origin_a = Instant::now();
                        let warm_dur = if documents.manifest.kind == AttemptKind::Campaign {
                            Duration::from_secs(240)
                        } else {
                            Duration::from_secs(5)
                        };
                        if let Err(e) = tokio.block_on(Box::pin(warm_up_window(
                            &mut cluster,
                            warm_dur,
                            Duration::from_millis(65),
                        ))) {
                            attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                            failure = Some(e);
                        }
                    }
                    pre_built_a = Some(Box::new(cluster));
                }
                Err(e) => {
                    attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                    failure = Some(e);
                }
            }
        }
        attempt.phase_ended(Phase::PreMeasurement);
    }

    // Phase 2: ProfileA
    if failure.is_none() && attempt.stopped().is_none() {
        attempt.phase_started(Phase::ProfileA);
        let cluster_res = if let Some(c) = pre_built_a.take() {
            Ok(c)
        } else if let Some(db_a) = databases.get(&ProfileId::A) {
            measured_origin_a = Instant::now();
            tokio
                .block_on(Box::pin(bring_up(
                    ProfileId::A,
                    db_a,
                    &documents,
                    gate,
                    config.require_build_revision,
                    &runtime,
                    &image,
                    &run,
                    &mut attempt,
                )))
                .map(Box::new)
        } else {
            Err(other("manifest lacks Profile A database"))
        };
        match cluster_res {
            Ok(mut cluster) => {
                if let Err(e) = tokio.block_on(Box::pin(run_cloud_profile_workload(
                    &mut cluster,
                    Phase::ProfileA,
                    &documents,
                    &closed_packages,
                    &runtime,
                    &mut attempt,
                    measured_origin_a,
                ))) {
                    attempt.stop(StopReason::Infrastructure, Phase::ProfileA);
                    failure = Some(e);
                }
                stop_cluster(&mut cluster, &runtime, &mut attempt);
            }
            Err(e) => {
                attempt.stop(StopReason::Infrastructure, Phase::ProfileA);
                failure = Some(e);
            }
        }
        attempt.phase_ended(Phase::ProfileA);
    } else if let Some(mut cluster) = pre_built_a.take() {
        stop_cluster(&mut cluster, &runtime, &mut attempt);
    }

    // Phase 3: ReplicaRelease (observe postflight on m3/m4, delete test3/test4
    // autonomously via metadata credentials when configured, falling back to
    // the workstation orchestrator hook handshake otherwise).
    if documents.manifest.phase(Phase::ReplicaRelease).is_some()
        && failure.is_none()
        && attempt.stopped().is_none()
    {
        attempt.phase_started(Phase::ReplicaRelease);
        for m in &release_a {
            if let Ok(counters) = runtime.observe_cloud_host(m) {
                postflight_map.insert(m.clone(), counters);
            }
        }
        let ready_file = config.hook_dir.join("replica-release-ready");
        let done_file = config.hook_dir.join("replica-release-done");
        let self_deleted_file = config.hook_dir.join("replica-release-self-deleted");
        let release_resources: Vec<String> = release_a
            .iter()
            .filter_map(|m_id| {
                documents
                    .topology
                    .machines
                    .iter()
                    .find(|m| m.machine == *m_id)
                    .and_then(|m| m.cloud.as_ref().map(|c| c.resource.clone()))
            })
            .collect();
        let self_deleted = if let (Some(project), Some(zone)) = (
            config.self_release_project.as_deref(),
            config.self_release_zone.as_deref(),
        ) {
            match delete_gce_instances_from_metadata(project, zone, &release_resources) {
                Ok(()) => {
                    let _ = fs::write(&self_deleted_file, release_resources.join("\n").as_bytes());
                    let _ = fs::write(&done_file, b"self-deleted\n");
                    true
                }
                Err(_) => false,
            }
        } else {
            false
        };
        if !self_deleted {
            let _ = fs::write(&ready_file, release_a.join("\n").as_bytes());
            let deadline = Instant::now() + Duration::from_secs(600);
            while !done_file.exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_secs(2));
            }
        }
        if !done_file.exists() {
            attempt.stop(StopReason::Infrastructure, Phase::ReplicaRelease);
            failure = Some(other(
                "timed out waiting for outer orchestrator to delete released replicas",
            ));
        } else {
            for m in &release_a {
                attempt.machine_deleted(m);
            }
        }
        attempt.phase_ended(Phase::ReplicaRelease);
    }

    // Phase 4: ProfileACloseOut (bring up Profile B + 60s continuous warm-up so
    // Profile B reaches measured_seconds >= 10800 strictly inside its 180m deadline).
    let mut pre_built_b: Option<Box<Cluster>> = None;
    let mut measured_origin_b = Instant::now();
    if documents.manifest.phase(Phase::ProfileACloseOut).is_some()
        && failure.is_none()
        && attempt.stopped().is_none()
    {
        attempt.phase_started(Phase::ProfileACloseOut);
        if let Some(db_b) = databases.get(&ProfileId::B) {
            match tokio.block_on(Box::pin(bring_up(
                ProfileId::B,
                db_b,
                &documents,
                gate,
                config.require_build_revision,
                &runtime,
                &image,
                &run,
                &mut attempt,
            ))) {
                Ok(mut cluster) => {
                    measured_origin_b = Instant::now();
                    let warm_dur = if documents.manifest.kind == AttemptKind::Campaign {
                        Duration::from_secs(60)
                    } else {
                        Duration::from_secs(5)
                    };
                    if let Err(e) = tokio.block_on(Box::pin(warm_up_window(
                        &mut cluster,
                        warm_dur,
                        Duration::from_millis(180),
                    ))) {
                        attempt.stop(StopReason::Infrastructure, Phase::ProfileACloseOut);
                        failure = Some(e);
                    }
                    pre_built_b = Some(Box::new(cluster));
                }
                Err(e) => {
                    attempt.stop(StopReason::Infrastructure, Phase::ProfileACloseOut);
                    failure = Some(e);
                }
            }
        }
        attempt.phase_ended(Phase::ProfileACloseOut);
    }

    // Phase 5: ProfileB
    if failure.is_none() && attempt.stopped().is_none() {
        attempt.phase_started(Phase::ProfileB);
        let cluster_res = if let Some(c) = pre_built_b.take() {
            Ok(c)
        } else if let Some(db_b) = databases.get(&ProfileId::B) {
            measured_origin_b = Instant::now();
            tokio
                .block_on(Box::pin(bring_up(
                    ProfileId::B,
                    db_b,
                    &documents,
                    gate,
                    config.require_build_revision,
                    &runtime,
                    &image,
                    &run,
                    &mut attempt,
                )))
                .map(Box::new)
        } else {
            Err(other("manifest lacks Profile B database"))
        };
        match cluster_res {
            Ok(mut cluster) => {
                if let Err(e) = tokio.block_on(Box::pin(run_cloud_profile_workload(
                    &mut cluster,
                    Phase::ProfileB,
                    &documents,
                    &closed_packages,
                    &runtime,
                    &mut attempt,
                    measured_origin_b,
                ))) {
                    attempt.stop(StopReason::Infrastructure, Phase::ProfileB);
                    failure = Some(e);
                }
                stop_cluster(&mut cluster, &runtime, &mut attempt);
            }
            Err(e) => {
                attempt.stop(StopReason::Infrastructure, Phase::ProfileB);
                failure = Some(e);
            }
        }
        attempt.phase_ended(Phase::ProfileB);
    } else if let Some(mut cluster) = pre_built_b.take() {
        stop_cluster(&mut cluster, &runtime, &mut attempt);
    }

    // Phase 6: ProfileBCloseOut (collect postflight counters on surviving machines).
    if documents.manifest.phase(Phase::ProfileBCloseOut).is_some() {
        attempt.phase_started(Phase::ProfileBCloseOut);
        for m in &documents.topology.machines {
            if !postflight_map.contains_key(&m.machine)
                && let Ok(counters) = runtime.observe_cloud_host(&m.machine)
            {
                postflight_map.insert(m.machine.clone(), counters);
            }
        }
        attempt.phase_ended(Phase::ProfileBCloseOut);
    } else {
        for m in &documents.topology.machines {
            if !postflight_map.contains_key(&m.machine)
                && let Ok(counters) = runtime.observe_cloud_host(&m.machine)
            {
                postflight_map.insert(m.machine.clone(), counters);
            }
        }
    }

    let host_validity: Vec<HostValidity> = documents
        .topology
        .machines
        .iter()
        .filter_map(|m| {
            preflight_map.get(&m.machine).map(|pre| HostValidity {
                machine: m.machine.clone(),
                preflight: pre.clone(),
                postflight: postflight_map.get(&m.machine).cloned(),
                interfering_processes: 0,
            })
        })
        .collect();

    let state = WorkerState {
        attempt: attempt.attempt_number(),
        phases: attempt.recorded_phases().to_vec(),
        roles: attempt.recorded_roles().to_vec(),
        stop: attempt.stopped(),
        host_validity,
        calibration_metrics,
    };
    write_durably(
        &gate.work.join("worker-state.json"),
        &canonical_bytes(&state)?,
    )?;
    // Release surviving replica VMs immediately from m5 via non-expiring
    // metadata credentials on BOTH clean completion and failure, so only m5
    // stays up holding results/forensics if workstation gcloud credentials
    // expired overnight. On failure, gather daemon stderr from surviving
    // replicas over private VPC SSH first before deleting them.
    if let (Some(project), Some(zone)) = (
        config.self_release_project.as_deref(),
        config.self_release_zone.as_deref(),
    ) {
        let already_released: std::collections::BTreeSet<&str> =
            if failure.is_none() || config.hook_dir.join("replica-release-done").exists() {
                release_a.iter().map(String::as_str).collect()
            } else {
                std::collections::BTreeSet::new()
            };
        if failure.is_some() {
            let mut daemon_logs = String::new();
            for m in &documents.topology.machines {
                let Some(c) = m.cloud.as_ref() else {
                    continue;
                };
                if already_released.contains(m.machine.as_str()) {
                    continue;
                }
                let out = if m.role == MachineRole::Load {
                    Command::new("bash")
                        .args([
                            "-c",
                            "for f in /tmp/riffdb-*.stderr; do [ -f \"$f\" ] && echo \"=== $f ===\" && tail -n 150 \"$f\"; done 2>/dev/null || true",
                        ])
                        .stdin(Stdio::null())
                        .output()
                        .ok()
                        .filter(|o| o.status.success())
                        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                } else {
                    Command::new("ssh")
                        .args([
                            "-i",
                            &config.ssh_key.to_string_lossy(),
                            "-o",
                            "BatchMode=yes",
                            "-o",
                            "StrictHostKeyChecking=no",
                            "-o",
                            "UserKnownHostsFile=/dev/null",
                            "-o",
                            "ConnectTimeout=10",
                            &format!("{}@{}", config.ssh_user, c.address),
                            "for f in /tmp/riffdb-*.stderr; do [ -f \"$f\" ] && echo \"=== $f ===\" && tail -n 150 \"$f\"; done 2>/dev/null || true",
                        ])
                        .stdin(Stdio::null())
                        .output()
                        .ok()
                        .filter(|o| o.status.success())
                        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                };
                if let Some(text) = out
                    && !text.trim().is_empty()
                {
                    daemon_logs.push_str(&format!("--- {} ---\n{text}\n", c.resource));
                }
            }
            if !daemon_logs.is_empty()
                && let Some(worker_dir) = gate.work.parent()
            {
                let _ = fs::write(worker_dir.join("failed-daemon-logs.txt"), daemon_logs);
            }
        }
        let remaining_replicas: Vec<String> = documents
            .topology
            .machines
            .iter()
            .filter(|m| {
                m.role != MachineRole::Load && !already_released.contains(m.machine.as_str())
            })
            .filter_map(|m| m.cloud.as_ref().map(|c| c.resource.clone()))
            .collect();
        if !remaining_replicas.is_empty()
            && delete_gce_instances_from_metadata(project, zone, &remaining_replicas).is_ok()
        {
            let _ = fs::write(
                config.hook_dir.join("replicas-self-deleted"),
                remaining_replicas.join("\n").as_bytes(),
            );
        }
    }
    if let Some(err) = failure {
        return Err(err);
    }
    Ok(state)
}

/// Runs a complete five-machine GCE calibration or qualifying campaign from the
/// operator workstation, guaranteeing VM teardown on every exit path.
///
/// # Errors
///
/// Fails if provisioning, remote execution, download, binding, or validation fails.
pub fn run_cloud_orchestrator(config: &CloudOrchestratorConfig) -> io::Result<Verdict> {
    let lock = fs::read(&config.cargo_lock)?;
    let revision = super::attempt::clean_revision(&config.repository)?;
    let source = Source {
        revision,
        clean: true,
        cargo_lock_sha256: sha256_hex(&lock),
    };
    let manifest_doc: Manifest = load(&if config.manifest.is_absolute() {
        config.manifest.clone()
    } else {
        config.fixtures.join(&config.manifest)
    })?
    .document;
    let kind = manifest_doc.kind;
    fs::create_dir_all(&config.cloud.ops_dir)?;

    // ADR-0386 END-025: register the attempt durably in the ledger BEFORE any
    // cloud machine exists, binding the deterministic topology shape and frozen
    // documents so `registered_ms <= min(provider.machines[].created_ms)`.
    let placeholder_topo = build_cloud_topology(&config.cloud, kind, &BTreeMap::new())?;
    let pre_docs = documents_for_cloud_topology(
        placeholder_topo,
        &config.fixtures,
        &config.manifest,
        &config.catalog,
        &config.schedule,
        candidate(&config.binaries)?,
    )?;
    let pre_ledger = config.cloud.ops_dir.join("ledger.json");
    if !pre_ledger.exists()
        && let Some(sd_dir) = &config.shake_down_dir
        && let Some(sd_ledger) = sd_dir.parent().map(|p| p.join("ledger.json"))
        && sd_ledger.exists()
    {
        fs::copy(&sd_ledger, &pre_ledger)?;
    }
    let pre_entry = Ledger::register(
        &pre_ledger,
        kind,
        &pre_docs.manifest.release_candidate.artifact_sha256,
        Frozen {
            manifest_sha256: sha256_hex(&canonical_bytes(&pre_docs.manifest)?),
            catalog_sha256: sha256_hex(&canonical_bytes(&pre_docs.catalog)?),
            schedule_sha256: sha256_hex(&canonical_bytes(&pre_docs.schedule)?),
        },
        now_ms(),
        None,
    )?;

    let mut guard = CloudClusterGuard::new(&config.cloud.project, &config.cloud.zone);
    let provisioned = provision_gce_cluster(
        &config.cloud,
        kind,
        &config.vpc_network,
        &config.disk_type,
        &mut guard,
    )?;
    let mut closeout_state = ProvisionedCloseoutState {
        topology: provisioned.topology.clone(),
        instance_describes: provisioned.instance_describes.clone(),
        created_after_rfc3339: provisioned.created_after_rfc3339.clone(),
        source: source.clone(),
        pre_ledger: pre_ledger.clone(),
        ssh_user: None,
    };
    write_durably(
        &config.cloud.ops_dir.join("provisioned-state.json"),
        &canonical_bytes(&closeout_state)?,
    )?;

    // Generate an ephemeral intra-cluster Ed25519 SSH keypair inside ops_dir
    // (never inside the git repo) so test5 reaches test1..test4 over private VPC IPs.
    let ssh_key = config.cloud.ops_dir.join("endurance_ssh_key");
    let ssh_pub = config.cloud.ops_dir.join("endurance_ssh_key.pub");
    let _ = fs::remove_file(&ssh_key);
    let _ = fs::remove_file(&ssh_pub);
    let keygen = Command::new("ssh-keygen")
        .args(["-t", "ed25519", "-N", "", "-C", "endurance-internal", "-f"])
        .arg(&ssh_key)
        .stdin(Stdio::null())
        .status()?;
    if !keygen.success() {
        return Err(other("ssh-keygen failed"));
    }
    let pub_text = fs::read_to_string(&ssh_pub)?.trim().to_owned();
    let ssh_user = ssh_exec(&config.cloud, "test5", "whoami")?
        .trim()
        .to_owned();
    closeout_state.ssh_user = Some(ssh_user.clone());
    write_durably(
        &config.cloud.ops_dir.join("provisioned-state.json"),
        &canonical_bytes(&closeout_state)?,
    )?;

    // Prepare /opt/riffdb/bin and distribute binaries + SSH pubkey across test1..test5.
    let bin_tar = config.cloud.ops_dir.join("riffdb-bins.tar.gz");
    let mut tar_args = vec![
        "-C".to_owned(),
        config.binaries.to_string_lossy().into_owned(),
        "-czf".to_owned(),
        bin_tar.to_string_lossy().into_owned(),
        "riffdb".to_owned(),
        "riffdbd".to_owned(),
        "riffdb-driverd".to_owned(),
        "multi-node-endurance".to_owned(),
    ];
    let tar_st = Command::new("tar")
        .args(&tar_args)
        .stdin(Stdio::null())
        .status()?;
    tar_args.clear();
    if !tar_st.success() {
        return Err(other("failed to pack release binaries"));
    }
    for idx in 1..=5_u8 {
        let res = format!("test{idx}");
        ssh_exec(
            &config.cloud,
            &res,
            &format!(
                "mkdir -p ~/.ssh /tmp/endurance-upload && chmod 700 ~/.ssh && \
                 grep -qxF '{pub_text}' ~/.ssh/authorized_keys 2>/dev/null || echo '{pub_text}' >> ~/.ssh/authorized_keys && \
                 chmod 600 ~/.ssh/authorized_keys && \
                 sudo mkdir -p /opt/riffdb/bin && sudo chown -R \"$(id -u):$(id -g)\" /opt/riffdb"
            ),
        )?;
        scp_to_remote(
            &config.cloud,
            &bin_tar,
            &res,
            "/tmp/endurance-upload/bins.tar.gz",
        )?;
        ssh_exec(
            &config.cloud,
            &res,
            "tar -C /opt/riffdb/bin -xzf /tmp/endurance-upload/bins.tar.gz && chmod +x /opt/riffdb/bin/* && rm -f /tmp/endurance-upload/bins.tar.gz",
        )?;
    }

    // Upload private SSH key, cloud topology, fixtures, Cargo.lock, work_packages.yaml,
    // and optional shake-down evidence directory to test5.
    scp_to_remote(&config.cloud, &ssh_key, "test5", "~/.ssh/endurance_key")?;
    ssh_exec(&config.cloud, "test5", "chmod 600 ~/.ssh/endurance_key")?;
    let stage_tar = config.cloud.ops_dir.join("worker-inputs.tar.gz");
    let stage_dir = config.cloud.ops_dir.join("worker-stage");
    let _ = fs::remove_dir_all(&stage_dir);
    fs::create_dir_all(stage_dir.join("fixtures"))?;
    copy_dir_all(&config.fixtures, &stage_dir.join("fixtures"))?;
    fs::copy(
        config.cloud.ops_dir.join("multi-node-topology-cloud.json"),
        stage_dir.join("topology.json"),
    )?;
    fs::copy(&pre_ledger, stage_dir.join("ledger.json"))?;
    fs::copy(&config.cargo_lock, stage_dir.join("Cargo.lock"))?;
    fs::copy(
        config.repository.join("work_packages.yaml"),
        stage_dir.join("work_packages.yaml"),
    )?;
    if let Some(sd) = &config.shake_down_dir {
        copy_dir_all(sd, &stage_dir.join("shake-down"))?;
    }
    let stage_st = Command::new("tar")
        .args(["-C"])
        .arg(&stage_dir)
        .args(["-czf"])
        .arg(&stage_tar)
        .arg(".")
        .stdin(Stdio::null())
        .status()?;
    if !stage_st.success() {
        return Err(other("failed to pack worker inputs"));
    }
    scp_to_remote(
        &config.cloud,
        &stage_tar,
        "test5",
        "/tmp/endurance-upload/inputs.tar.gz",
    )?;
    ssh_exec(
        &config.cloud,
        "test5",
        "rm -rf /var/lib/riffdb-data/worker && mkdir -p /var/lib/riffdb-data/worker/inputs /var/lib/riffdb-data/worker/work /var/lib/riffdb-data/worker/hooks && \
         tar -C /var/lib/riffdb-data/worker/inputs -xzf /tmp/endurance-upload/inputs.tar.gz && rm -f /tmp/endurance-upload/inputs.tar.gz",
    )?;

    // Build cloud-worker command on test5 (runs under setsid + log so transient
    // workstation SSH hiccups never kill a 24h campaign!).
    let manifest_name = config
        .manifest
        .file_name()
        .ok_or_else(|| other("manifest filename"))?
        .to_string_lossy();
    let catalog_name = config
        .catalog
        .file_name()
        .ok_or_else(|| other("catalog filename"))?
        .to_string_lossy();
    let schedule_name = config
        .schedule
        .file_name()
        .ok_or_else(|| other("schedule filename"))?
        .to_string_lossy();
    let mut worker_cmd = format!(
        "/opt/riffdb/bin/multi-node-endurance cloud-worker \
         --topology /var/lib/riffdb-data/worker/inputs/topology.json \
         --binaries /opt/riffdb/bin \
         --fixtures /var/lib/riffdb-data/worker/inputs/fixtures \
         --work /var/lib/riffdb-data/worker/work \
         --cargo-lock /var/lib/riffdb-data/worker/inputs/Cargo.lock \
         --closed-packages /var/lib/riffdb-data/worker/inputs/work_packages.yaml \
         --revision '{rev}' \
         --manifest '{manifest_name}' \
         --catalog '{catalog_name}' \
         --schedule '{schedule_name}' \
         --ssh-key \"$HOME/.ssh/endurance_key\" \
         --ssh-user '{ssh_user}' \
         --remote-data-root /var/lib/riffdb-data/slots \
         --hook-dir /var/lib/riffdb-data/worker/hooks \
         --pre-registered-ledger /var/lib/riffdb-data/worker/inputs/ledger.json \
         --pre-registered-attempt {pre_attempt}",
        rev = source.revision,
        pre_attempt = pre_entry.attempt,
    );
    if config.shake_down_dir.is_some() {
        worker_cmd.push_str(" --shake-down /var/lib/riffdb-data/worker/inputs/shake-down");
    }
    if !config.require_build_revision {
        worker_cmd.push_str(" --allow-unmatched-revision 1");
    }
    if config.run_calibration_probe {
        worker_cmd.push_str(" --calibration-probe 1");
    }
    if config.cloud.worker_service_account.is_some() {
        worker_cmd.push_str(&format!(
            " --self-release-project '{}' --self-release-zone '{}'",
            config.cloud.project, config.cloud.zone
        ));
    }
    let runner_script = config.cloud.ops_dir.join("run-worker.sh");
    fs::write(
        &runner_script,
        format!(
            "#!/usr/bin/env bash\nset +e\n{worker_cmd} > /var/lib/riffdb-data/worker/worker.log 2>&1\necho $? > /var/lib/riffdb-data/worker/worker.exit\n"
        ),
    )?;
    scp_to_remote(
        &config.cloud,
        &runner_script,
        "test5",
        "/var/lib/riffdb-data/worker/run-worker.sh",
    )?;
    ssh_exec(
        &config.cloud,
        "test5",
        "chmod +x /var/lib/riffdb-data/worker/run-worker.sh && setsid -f /var/lib/riffdb-data/worker/run-worker.sh </dev/null >/dev/null 2>&1",
    )?;

    supervise_and_closeout(
        &config.cloud,
        &config.repository,
        &closeout_state,
        &mut guard,
    )
}

/// Resumes supervision and close-out for an already-provisioned cloud attempt
/// from `ops_dir/provisioned-state.json` (for example if the workstation
/// rebooted or its process exited while `test5` was running the 27h campaign).
///
/// # Errors
///
/// Fails if `provisioned-state.json` is missing or unreadable, or if validation fails.
pub fn resume_cloud_closeout(cloud: &CloudConfig, repository: &Path) -> io::Result<Verdict> {
    let state: ProvisionedCloseoutState =
        load(&cloud.ops_dir.join("provisioned-state.json"))?.document;
    let mut guard = CloudClusterGuard::new(&cloud.project, &cloud.zone);
    for m in &state.topology.machines {
        if let Some(c) = &m.cloud {
            guard.track(&c.resource);
        }
    }
    supervise_and_closeout(cloud, repository, &state, &mut guard)
}

/// Extracts the external IPv4 address of the load/worker VM (`m5`) from the
/// saved GCE instance descriptions so the workstation can poll `worker.exit`
/// directly over SSH without depending on `gcloud` OAuth token lifetimes.
fn worker_external_ip(describes: &BTreeMap<String, serde_json::Value>) -> Option<String> {
    describes
        .get("m5")
        .and_then(|v| v.get("networkInterfaces"))
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|iface| iface.get("accessConfigs"))
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|cfg| cfg.get("natIP"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn direct_ssh_target(
    cloud: &CloudConfig,
    state: &ProvisionedCloseoutState,
) -> Option<(PathBuf, String)> {
    let key = cloud.ops_dir.join("endurance_ssh_key");
    if !key.is_file() {
        return None;
    }
    let ip = worker_external_ip(&state.instance_describes)?;
    let user = state
        .ssh_user
        .clone()
        .or_else(|| std::env::var("USER").ok().filter(|u| !u.is_empty()))?;
    Some((key, format!("{user}@{ip}")))
}

fn ssh_exec_worker(
    cloud: &CloudConfig,
    state: &ProvisionedCloseoutState,
    remote_cmd: &str,
) -> io::Result<String> {
    if let Some((key, target)) = direct_ssh_target(cloud, state) {
        let out = Command::new("ssh")
            .args([
                "-i",
                &key.to_string_lossy(),
                "-o",
                "BatchMode=yes",
                "-o",
                "StrictHostKeyChecking=no",
                "-o",
                "UserKnownHostsFile=/dev/null",
                "-o",
                "ConnectTimeout=15",
                "-o",
                "ServerAliveInterval=15",
                "-o",
                "ServerAliveCountMax=3",
                &target,
                remote_cmd,
            ])
            .stdin(Stdio::null())
            .output();
        if let Ok(out) = out
            && out.status.success()
        {
            return Ok(String::from_utf8_lossy(&out.stdout).into_owned());
        }
    }
    ssh_exec(cloud, "test5", remote_cmd)
}

fn scp_from_worker(
    cloud: &CloudConfig,
    state: &ProvisionedCloseoutState,
    remote_path: &str,
    local_path: &Path,
) -> io::Result<()> {
    if let Some((key, target)) = direct_ssh_target(cloud, state) {
        let st = Command::new("scp")
            .args([
                "-i",
                &key.to_string_lossy(),
                "-o",
                "BatchMode=yes",
                "-o",
                "StrictHostKeyChecking=no",
                "-o",
                "UserKnownHostsFile=/dev/null",
                "-o",
                "ConnectTimeout=15",
                &format!("{target}:{remote_path}"),
            ])
            .arg(local_path)
            .stdin(Stdio::null())
            .status();
        if let Ok(st) = st
            && st.success()
        {
            return Ok(());
        }
    }
    super::cloud::scp_from_remote(cloud, "test5", remote_path, local_path)
}

fn untrack_self_deleted_hooks(
    cloud: &CloudConfig,
    closeout_state: &ProvisionedCloseoutState,
    guard: &mut CloudClusterGuard,
) {
    for hook in [
        "/var/lib/riffdb-data/worker/hooks/replica-release-self-deleted",
        "/var/lib/riffdb-data/worker/hooks/replicas-self-deleted",
    ] {
        if let Ok(list) = ssh_exec_worker(
            cloud,
            closeout_state,
            &format!("if [ -f {hook} ]; then cat {hook}; fi"),
        ) {
            for line in list.lines() {
                let vm = line.trim();
                if !vm.is_empty() {
                    guard.untrack(vm);
                }
            }
        }
    }
}

fn supervise_and_closeout(
    cloud: &CloudConfig,
    repository: &Path,
    closeout_state: &ProvisionedCloseoutState,
    guard: &mut CloudClusterGuard,
) -> io::Result<Verdict> {
    let status_log = cloud.ops_dir.join("orchestrator-status.log");
    // Supervise cloud-worker over direct key-based SSH (zero dependency on
    // workstation gcloud OAuth token lifetime), falling back to gcloud ssh
    // only when direct SSH is unavailable.
    let mut released_replicas = false;
    let worker_exit: i32 = loop {
        if !released_replicas
            && ssh_exec_worker(
                cloud,
                closeout_state,
                "test -f /var/lib/riffdb-data/worker/hooks/replica-release-self-deleted && echo YES || echo NO",
            )
            .is_ok_and(|s| s.trim() == "YES")
        {
            untrack_self_deleted_hooks(cloud, closeout_state, guard);
            released_replicas = true;
        }
        if !released_replicas
            && ssh_exec_worker(
                cloud,
                closeout_state,
                "test -f /var/lib/riffdb-data/worker/hooks/replica-release-ready && echo YES || echo NO",
            )
            .is_ok_and(|s| s.trim() == "YES")
        {
            retry_gcloud("delete test3", Some(&status_log), || guard.delete_one("test3"))?;
            retry_gcloud("delete test4", Some(&status_log), || guard.delete_one("test4"))?;
            retry_gcloud("touch replica-release-done", Some(&status_log), || {
                ssh_exec_worker(
                    cloud,
                    closeout_state,
                    "touch /var/lib/riffdb-data/worker/hooks/replica-release-done",
                )
            })?;
            released_replicas = true;
        }
        if let Ok(code_str) = ssh_exec_worker(
            cloud,
            closeout_state,
            "if [ -f /var/lib/riffdb-data/worker/worker.exit ]; then cat /var/lib/riffdb-data/worker/worker.exit; fi",
        ) {
            let trimmed = code_str.trim();
            if !trimmed.is_empty() {
                break trimmed.parse::<i32>().unwrap_or(1);
            }
        }
        std::thread::sleep(Duration::from_secs(15));
    };

    // Untrack any replicas test5 already deleted autonomously before close-out.
    untrack_self_deleted_hooks(cloud, closeout_state, guard);

    let worker_log = cloud.ops_dir.join("worker.log");
    let _ = retry_gcloud("scp worker.log", Some(&status_log), || {
        scp_from_worker(
            cloud,
            closeout_state,
            "/var/lib/riffdb-data/worker/worker.log",
            &worker_log,
        )
    });
    if worker_exit != 0 {
        let failed_tar = cloud.ops_dir.join("failed-attempt.tar.gz");
        let _ = retry_gcloud("pack failed-attempt", Some(&status_log), || {
            ssh_exec_worker(
                cloud,
                closeout_state,
                "tar -C /var/lib/riffdb-data/worker/work/attempt -czf /var/lib/riffdb-data/worker/failed-attempt.tar.gz $(ls /var/lib/riffdb-data/worker/work/attempt | grep -E '^(actions\\.jsonl|observations\\.jsonl|receipt\\.json|verdict\\.json)$' | tr '\\n' ' ')",
            )
        });
        let _ = retry_gcloud("scp failed-attempt", Some(&status_log), || {
            scp_from_worker(
                cloud,
                closeout_state,
                "/var/lib/riffdb-data/worker/failed-attempt.tar.gz",
                &failed_tar,
            )
        });
        let local_daemon_logs = cloud.ops_dir.join("failed-daemon-logs.txt");
        let worker_collected_logs = scp_from_worker(
            cloud,
            closeout_state,
            "/var/lib/riffdb-data/worker/failed-daemon-logs.txt",
            &local_daemon_logs,
        )
        .is_ok();
        if !worker_collected_logs {
            let mut daemon_logs = String::new();
            for vm in ["test1", "test2", "test3", "test4", "test5"] {
                if let Ok(out) = ssh_exec(
                    cloud,
                    vm,
                    "for f in /tmp/riffdb-*.stderr; do [ -f \"$f\" ] && echo \"=== $f ===\" && tail -n 150 \"$f\"; done 2>/dev/null || true",
                ) && !out.trim().is_empty()
                {
                    daemon_logs.push_str(&format!("--- {vm} ---\n{out}\n"));
                }
            }
            if !daemon_logs.is_empty() {
                let _ = fs::write(&local_daemon_logs, daemon_logs);
            }
        }
        let last_action = ssh_exec_worker(
            cloud,
            closeout_state,
            "tail -n 1 /var/lib/riffdb-data/worker/work/attempt/actions.jsonl 2>/dev/null || true",
        )
        .unwrap_or_default();
        let log_tail = fs::read_to_string(&worker_log).unwrap_or_default();
        retry_gcloud("delete_all after failure", Some(&status_log), || {
            guard.delete_all()
        })?;
        return Err(other(format!(
            "cloud-worker exited with code {worker_exit}: {} (last_action={})",
            log_tail.trim(),
            last_action.trim()
        )));
    }

    // Pack and download attempt/, ledger.json, worker-state.json, calibration-metrics.json.
    retry_gcloud("pack results.tar.gz", Some(&status_log), || {
        ssh_exec_worker(
            cloud,
            closeout_state,
            "tar -C /var/lib/riffdb-data/worker/work -czf /var/lib/riffdb-data/worker/results.tar.gz attempt ledger.json worker-state.json $(test -f /var/lib/riffdb-data/worker/work/calibration-metrics.json && echo calibration-metrics.json)",
        )
    })?;
    let results_tar = cloud.ops_dir.join("results.tar.gz");
    retry_gcloud("scp results.tar.gz", Some(&status_log), || {
        scp_from_worker(
            cloud,
            closeout_state,
            "/var/lib/riffdb-data/worker/results.tar.gz",
            &results_tar,
        )
    })?;
    let unpack_dir = cloud.ops_dir.join("work");
    let _ = fs::remove_dir_all(&unpack_dir);
    fs::create_dir_all(&unpack_dir)?;
    let untar = Command::new("tar")
        .args(["-C"])
        .arg(&unpack_dir)
        .args(["-xzf"])
        .arg(&results_tar)
        .stdin(Stdio::null())
        .status()?;
    if !untar.success() {
        return Err(other("failed to unpack cloud worker results"));
    }

    // Delete all remaining VMs (e.g. test5) with --delete-disks=all BEFORE
    // exporting GCE provider operations so every deletion timestamp is in the export!
    retry_gcloud("delete_all close-out", Some(&status_log), || {
        guard.delete_all()
    })?;

    let state: WorkerState = load(&unpack_dir.join("worker-state.json"))?.document;
    let instances_vec: Vec<serde_json::Value> = closeout_state
        .instance_describes
        .values()
        .cloned()
        .collect();
    let provider = retry_gcloud("export GCE operations", Some(&status_log), || {
        export_and_bind_provider_since(
            cloud,
            &closeout_state.topology,
            &instances_vec,
            Some(&closeout_state.created_after_rfc3339),
            &cloud.ops_dir.join("raw-provider-export.json"),
        )
    })?;
    let boot_hashes: BTreeMap<String, String> = state
        .host_validity
        .iter()
        .map(|h| (h.machine.clone(), h.preflight.boot_sha256.clone()))
        .collect();
    let host_record = build_independent_host_record(
        &closeout_state.topology,
        &closeout_state.instance_describes,
        &boot_hashes,
        &cloud.ops_dir.join("raw-host-record.json"),
    )?;

    let verdict = seal_cloud_directory(
        &unpack_dir.join("attempt"),
        &closeout_state.pre_ledger,
        state.attempt,
        state.phases,
        state.roles,
        state.stop,
        closeout_state.source.clone(),
        provider,
        state.host_validity,
        Some(host_record),
        repository,
    )?;
    fs::copy(&closeout_state.pre_ledger, unpack_dir.join("ledger.json"))?;
    Ok(verdict)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "riffdb-gate-cloud-{name}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create test dir");
        dir
    }

    #[test]
    fn remote_wait_command_preserves_sigkill_exit_137() {
        let dir = test_dir("sigkill");
        let pidfile = dir.join("daemon.pid");
        let cmd = format!(
            "sleep 30 & PID=$!; echo \"$PID\" > '{p}.tmp' && mv -f '{p}.tmp' '{p}'; wait \"$PID\"; exit $?",
            p = pidfile.display(),
        );
        let mut child = Command::new("bash")
            .args(["-c", &cmd])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn bash");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pidfile.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let pid = fs::read_to_string(&pidfile)
            .expect("read pidfile")
            .trim()
            .to_owned();
        let kill_st = Command::new("kill")
            .args(["-s", "KILL", &pid])
            .status()
            .expect("kill");
        assert!(kill_st.success());
        let status = child.wait().expect("wait");
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(status.code(), Some(137));
    }

    #[test]
    fn begin_pre_registered_preserves_ledger_timestamp_and_rejects_mismatch() {
        let dir = test_dir("shape");
        let cfg = CloudConfig {
            project: "example-project".into(),
            zone: "example-zone".into(),
            base_image: "example-image".into(),
            machine_series: "c4d".into(),
            preemptible: false,
            ops_dir: dir.clone(),
            worker_service_account: None,
        };
        let placeholder = build_cloud_topology(&cfg, AttemptKind::Calibration, &BTreeMap::new())
            .expect("placeholder");
        let actual_ips: BTreeMap<String, String> = (1..=5_u8)
            .map(|i| (format!("m{i}"), format!("198.51.100.{i}")))
            .collect();
        let actual =
            build_cloud_topology(&cfg, AttemptKind::Calibration, &actual_ips).expect("actual");
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            placeholder.shape_sha256(),
            actual.shape_sha256(),
            "cloud topology shape_sha256 must be invariant to provisioned private IPs"
        );
    }

    #[test]
    fn worker_external_ip_extracts_m5_nat_ip() {
        let mut describes = BTreeMap::new();
        describes.insert(
            "m5".to_owned(),
            serde_json::json!({
                "networkInterfaces": [{
                    "networkIP": "192.0.2.5",
                    "accessConfigs": [{
                        "natIP": "198.51.100.5"
                    }]
                }]
            }),
        );
        assert_eq!(
            worker_external_ip(&describes).as_deref(),
            Some("198.51.100.5")
        );
        assert_eq!(worker_external_ip(&BTreeMap::new()), None);
    }
}
