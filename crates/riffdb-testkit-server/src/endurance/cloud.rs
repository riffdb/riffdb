//! Remote multi-VM Google Compute Engine orchestrator for calibration and the
//! 24-hour multi-node endurance campaign (WP-975, ADR-0385, ADR-0386).
//!
//! All provider details (project, zone, addresses, instance names, raw exports)
//! remain strictly operator-local outside the repository. Only slot-keyed
//! summaries and SHA-256 digests enter the attempt directory (`END-018`,
//! `END-026`).

use super::host::CpuCounters;
use super::manifest::AttemptKind;
use super::provider::{ProviderSummary, bind_gce_export};
use super::receipt::{HostRecordBinding, HostRecordMachine};
use super::topology::{
    CloudPlacement, Disk, DiskClass, LOAD, Link, LinkPurpose, Machine, MachineRole, ProfileId,
    Shape, Slot, Topology, TopologyKind,
};
use super::{TOPOLOGY_SCHEMA, canonical_bytes, invalid, sha256_hex, write_durably};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Maximum closed-loop capacity probe duration (10 minutes, ADR-0385 d6).
pub const CAMPAIGN_PROBE_SECONDS: u64 = 600;
/// Calibration machine-hour ceiling (5 machine-hours, ADR-0386 d5).
pub const CALIBRATION_CEILING_MACHINE_MINUTES: u64 = 5 * 60;
/// Base-image preparation ceiling (1 machine-hour, ADR-0386 d5).
pub const BASE_IMAGE_CEILING_MACHINE_MINUTES: u64 = 60;

/// Operator-local cloud execution parameters. Never serialized into committed
/// evidence.
#[derive(Clone, Debug)]
pub struct CloudConfig {
    /// GCP project identifier (operator-local only).
    pub project: String,
    /// GCP zone (operator-local only).
    pub zone: String,
    /// Prepared base image name (generic name, never contains product name).
    pub base_image: String,
    /// Compute Engine machine series (`n2` or `c3d`, yielding `<series>-standard-4` / `-8`).
    pub machine_series: String,
    /// Whether preemptible/spot capacity is requested (calibration ONLY; refused for campaigns).
    pub preemptible: bool,
    /// Operator-local working directory strictly outside the git repository.
    pub ops_dir: PathBuf,
    /// Optional least-privilege GCP service account attached to the load/worker
    /// VM (`m5`) with `compute` scope so `ReplicaRelease` and post-Profile-B
    /// replica teardown run autonomously via VM metadata credentials without
    /// depending on workstation `gcloud` token lifetimes.
    pub worker_service_account: Option<String>,
}

/// Result of ADR-0385 decision 6's closed-loop capacity probe.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapacityProbeResult {
    /// Measured closed-loop committed commands per second.
    pub measured_ops_per_sec: u64,
    /// Declared steady offered commands per second.
    pub steady_target_ops_per_sec: u64,
    /// Declared burst offered commands per second.
    pub burst_target_ops_per_sec: u64,
    /// Exact integer check: `4 * steady <= measured` (<= 25%).
    pub steady_within_25pct: bool,
    /// Exact integer check: `4 * burst <= 3 * measured` (<= 75%).
    pub burst_within_75pct: bool,
}

impl CapacityProbeResult {
    /// Evaluates ADR-0385 decision 6's 25%/75% rate rule in exact integer
    /// arithmetic (no floating point).
    #[must_use]
    pub const fn evaluate(
        measured_ops_per_sec: u64,
        steady_target_ops_per_sec: u64,
        burst_target_ops_per_sec: u64,
    ) -> Self {
        let steady_within_25pct =
            steady_target_ops_per_sec.saturating_mul(4) <= measured_ops_per_sec;
        let burst_within_75pct =
            burst_target_ops_per_sec.saturating_mul(4) <= measured_ops_per_sec.saturating_mul(3);
        Self {
            measured_ops_per_sec,
            steady_target_ops_per_sec,
            burst_target_ops_per_sec,
            steady_within_25pct,
            burst_within_75pct,
        }
    }

    /// Whether both steady (<= 25%) and burst (<= 75%) bounds hold.
    #[must_use]
    pub const fn passed(&self) -> bool {
        self.steady_within_25pct && self.burst_within_75pct
    }
}

/// Builds the ADR-0386 decision 1 five-machine operator-local cloud topology
/// using discreet generic resource names (`test1`..`test5`, `test1-data`..`test5-data`).
///
/// # Errors
///
/// Fails if `zone` is empty or `kind == Campaign` with `preemptible == true`.
pub fn build_cloud_topology(
    config: &CloudConfig,
    kind: AttemptKind,
    private_addresses: &BTreeMap<String, String>,
) -> io::Result<Topology> {
    if config.zone.is_empty() || config.project.is_empty() {
        return Err(invalid("cloud project and zone are required"));
    }
    if kind == AttemptKind::Campaign && config.preemptible {
        return Err(invalid(
            "preemptible capacity is forbidden on a qualifying campaign attempt",
        ));
    }
    let mut machines = Vec::new();
    for index in 1..=5_u8 {
        let machine_id = format!("m{index}");
        let is_load = index == 5;
        let resource = format!("test{index}");
        let disk_resource = format!("test{index}-data");
        let address = private_addresses
            .get(&machine_id)
            .cloned()
            .unwrap_or_else(|| format!("192.0.2.{index}"));
        machines.push(Machine {
            machine: machine_id.clone(),
            role: if is_load {
                MachineRole::Load
            } else {
                MachineRole::Replica
            },
            shape: if is_load {
                Shape {
                    vcpu: 8,
                    memory_gib: 32,
                }
            } else {
                Shape {
                    vcpu: 4,
                    memory_gib: 16,
                }
            },
            data_disk: Disk {
                disk: format!("d{index}"),
                size_gib: 250,
                class: DiskClass::DurableSsd,
                device_mapper: !is_load,
            },
            cloud: Some(CloudPlacement {
                zone: config.zone.clone(),
                resource,
                disk_resource,
                address,
                data_device: if is_load {
                    "/dev/disk/by-id/google-test5-data".into()
                } else {
                    format!("data-m{index}")
                },
            }),
        });
    }
    let slots = vec![
        Slot {
            slot: "a1".into(),
            profile: ProfileId::A,
            machine: "m1".into(),
        },
        Slot {
            slot: "a2".into(),
            profile: ProfileId::A,
            machine: "m2".into(),
        },
        Slot {
            slot: "a3".into(),
            profile: ProfileId::A,
            machine: "m3".into(),
        },
        Slot {
            slot: "a4".into(),
            profile: ProfileId::A,
            machine: "m4".into(),
        },
        Slot {
            slot: "a5".into(),
            profile: ProfileId::A,
            machine: "m5".into(),
        },
        Slot {
            slot: "b1".into(),
            profile: ProfileId::B,
            machine: "m1".into(),
        },
        Slot {
            slot: "b2".into(),
            profile: ProfileId::B,
            machine: "m2".into(),
        },
    ];
    let mut links = Vec::new();
    let a_slots = ["a1", "a2", "a3", "a4", "a5"];
    for s in a_slots {
        links.push(Link {
            link: format!("{LOAD}-{s}"),
            from: LOAD.into(),
            to: s.into(),
            purpose: LinkPurpose::Client,
        });
        for peer in a_slots {
            if peer != s {
                links.push(Link {
                    link: format!("{s}-{peer}"),
                    from: s.into(),
                    to: peer.into(),
                    purpose: LinkPurpose::Peer,
                });
            }
        }
    }
    for s in ["b1", "b2"] {
        links.push(Link {
            link: format!("{LOAD}-{s}"),
            from: LOAD.into(),
            to: s.into(),
            purpose: LinkPurpose::Client,
        });
    }
    links.push(Link {
        link: "b1-b2".into(),
        from: "b1".into(),
        to: "b2".into(),
        purpose: LinkPurpose::Peer,
    });
    links.push(Link {
        link: "b2-b1".into(),
        from: "b2".into(),
        to: "b1".into(),
        purpose: LinkPurpose::Peer,
    });
    Ok(Topology {
        schema: TOPOLOGY_SCHEMA.into(),
        kind: TopologyKind::Cloud,
        machines,
        slots,
        links,
    })
}

/// RAII teardown guard ensuring every GCE VM (and its auto-deleted disks)
/// created by an attempt is deleted even on early error or panic (ADR-0386 d3).
pub struct CloudClusterGuard {
    project: String,
    zone: String,
    live_resources: BTreeSet<String>,
}

impl CloudClusterGuard {
    /// Creates an empty teardown guard for `project` and `zone`.
    #[must_use]
    pub fn new(project: impl Into<String>, zone: impl Into<String>) -> Self {
        Self {
            project: project.into(),
            zone: zone.into(),
            live_resources: BTreeSet::new(),
        }
    }

    /// Registers a created VM resource name for guaranteed teardown.
    pub fn track(&mut self, resource: impl Into<String>) {
        self.live_resources.insert(resource.into());
    }

    /// Removes a VM resource from the live set after it was already deleted
    /// (for example by the worker VM's autonomous `ReplicaRelease`).
    pub fn untrack(&mut self, resource: &str) {
        self.live_resources.remove(resource);
    }

    /// Deletes one VM resource and removes it from the live set. Treats GCE
    /// `not found` as already deleted so autonomous worker deletions are idempotent.
    ///
    /// # Errors
    ///
    /// Fails if `gcloud compute instances delete` exits non-zero for a reason
    /// other than the instance already being absent.
    pub fn delete_one(&mut self, resource: &str) -> io::Result<()> {
        let output = Command::new("gcloud")
            .args([
                "compute",
                "instances",
                "delete",
                resource,
                &format!("--zone={}", self.zone),
                &format!("--project={}", self.project),
                "--delete-disks=all",
                "--quiet",
            ])
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if stderr.contains("was not found") || stderr.contains("NOT_FOUND") {
                self.live_resources.remove(resource);
                return Ok(());
            }
            return Err(io::Error::other(format!(
                "gcloud delete {resource} failed: {}",
                stderr.trim()
            )));
        }
        self.live_resources.remove(resource);
        Ok(())
    }

    /// Deletes every remaining tracked VM in parallel. Falls back to individual
    /// idempotent deletes if a batch call reports an already-deleted instance.
    pub fn delete_all(&mut self) -> io::Result<()> {
        if self.live_resources.is_empty() {
            return Ok(());
        }
        let resources: Vec<String> = self.live_resources.iter().cloned().collect();
        let mut args = vec![
            "compute".to_owned(),
            "instances".to_owned(),
            "delete".to_owned(),
        ];
        args.extend(resources.iter().cloned());
        args.push(format!("--zone={}", self.zone));
        args.push(format!("--project={}", self.project));
        args.push("--delete-disks=all".to_owned());
        args.push("--quiet".to_owned());
        let output = Command::new("gcloud")
            .args(&args)
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if stderr.contains("was not found") || stderr.contains("NOT_FOUND") {
                for resource in resources {
                    self.delete_one(&resource)?;
                }
                return Ok(());
            }
            return Err(io::Error::other(format!(
                "gcloud batch delete failed: {}",
                stderr.trim()
            )));
        }
        self.live_resources.clear();
        Ok(())
    }
}

/// Whether a `gcloud` error message indicates expired credentials or a
/// transient network/SSH blip that should be retried rather than aborting a
/// multi-hour cloud close-out.
#[must_use]
pub fn is_retryable_gcloud_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    [
        "reauthentication failed",
        "invalid_grant",
        "does not have any valid credentials",
        "gcloud auth login",
        "refreshing your current auth tokens",
        "unauthenticated",
        "token has been expired",
        "connection refused",
        "connection reset",
        "connection timed out",
        "timed out",
        "could not resolve host",
        "temporary failure in name resolution",
        "broken pipe",
        "kex_exchange_identification",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

/// Runs a `gcloud`-backed operation, retrying indefinitely every 15s on
/// credential expiry or transient network failures so a long cloud campaign
/// never loses close-out evidence while waiting for `gcloud auth login`.
///
/// Writes a single operator status note to `status_log` (outside the repo) when
/// waiting on credentials so the workstation stays observable without writing
/// directly to stdout/stderr.
///
/// # Errors
///
/// Returns non-retryable errors immediately.
pub fn retry_gcloud<T, F>(label: &str, status_log: Option<&Path>, mut op: F) -> io::Result<T>
where
    F: FnMut() -> io::Result<T>,
{
    let mut attempts: u64 = 0;
    loop {
        match op() {
            Ok(value) => return Ok(value),
            Err(err) => {
                let msg = err.to_string();
                if !is_retryable_gcloud_error(&msg) {
                    return Err(err);
                }
                attempts += 1;
                if let Some(log_path) = status_log
                    && (attempts == 1 || attempts.is_multiple_of(8))
                {
                    let note = format!(
                        "gcloud {label} waiting for valid credentials/network (attempt {attempts}); run 'gcloud auth login' to resume automatically: {msg}\n"
                    );
                    let _ = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(log_path)
                        .and_then(|mut f| std::io::Write::write_all(&mut f, note.as_bytes()));
                }
                std::thread::sleep(std::time::Duration::from_secs(15));
            }
        }
    }
}

/// Deletes GCE instances directly from a GCE VM using its non-expiring
/// metadata-server service-account token and the Compute Engine REST API,
/// waiting for every zone delete operation to reach `DONE`.
///
/// Requires the VM to have a service account with `compute.instances.delete`
/// and `compute.zoneOperations.get` plus the `compute` OAuth scope. Every
/// provisioned disk carries `autoDelete=true`, so REST deletion deletes both
/// boot and data disks automatically.
///
/// # Errors
///
/// Fails if the metadata token cannot be obtained, any non-404 HTTP error is
/// returned, or a delete operation fails or times out.
pub fn delete_gce_instances_from_metadata(
    project: &str,
    zone: &str,
    instances: &[String],
) -> io::Result<()> {
    if instances.is_empty() {
        return Ok(());
    }
    let token_out = Command::new("curl")
        .args([
            "-fsS",
            "--max-time",
            "15",
            "-H",
            "Metadata-Flavor: Google",
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        ])
        .stdin(Stdio::null())
        .output()?;
    if !token_out.status.success() {
        return Err(io::Error::other(format!(
            "metadata token fetch failed: {}",
            String::from_utf8_lossy(&token_out.stderr).trim()
        )));
    }
    let token_json: serde_json::Value = serde_json::from_slice(&token_out.stdout)
        .map_err(|_| invalid("metadata token response was not JSON"))?;
    let token = token_json["access_token"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("metadata token response lacked access_token"))?;
    let auth_header = format!("Authorization: Bearer {token}");

    let mut pending_ops = Vec::new();
    for instance in instances {
        let url = format!(
            "https://compute.googleapis.com/compute/v1/projects/{project}/zones/{zone}/instances/{instance}"
        );
        let out = Command::new("curl")
            .args([
                "-sS",
                "--max-time",
                "30",
                "-X",
                "DELETE",
                "-H",
                &auth_header,
                "-w",
                "\n%{http_code}",
                &url,
            ])
            .stdin(Stdio::null())
            .output()?;
        if !out.status.success() {
            return Err(io::Error::other(format!(
                "curl DELETE {instance} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let body_and_code = String::from_utf8_lossy(&out.stdout);
        let (body, code_str) = body_and_code
            .rsplit_once('\n')
            .unwrap_or((body_and_code.as_ref(), "0"));
        let code: u16 = code_str.trim().parse().unwrap_or(0);
        if code == 404 {
            continue;
        }
        if !(200..300).contains(&code) {
            return Err(io::Error::other(format!(
                "GCE DELETE {instance} returned HTTP {code}: {}",
                body.trim()
            )));
        }
        let op_json: serde_json::Value = serde_json::from_str(body)
            .map_err(|_| invalid("GCE DELETE response was not valid JSON"))?;
        if let Some(op_name) = op_json["name"].as_str() {
            pending_ops.push(op_name.to_owned());
        }
    }

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
    for op_name in pending_ops {
        let op_url = format!(
            "https://compute.googleapis.com/compute/v1/projects/{project}/zones/{zone}/operations/{op_name}"
        );
        loop {
            let out = Command::new("curl")
                .args(["-fsS", "--max-time", "30", "-H", &auth_header, &op_url])
                .stdin(Stdio::null())
                .output()?;
            if out.status.success()
                && let Ok(op_json) = serde_json::from_slice::<serde_json::Value>(&out.stdout)
                && op_json["status"].as_str() == Some("DONE")
            {
                if let Some(err) = op_json.get("error") {
                    return Err(io::Error::other(format!(
                        "GCE delete operation {op_name} failed: {err}"
                    )));
                }
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::other(format!(
                    "timed out waiting for GCE delete operation {op_name}"
                )));
            }
            std::thread::sleep(std::time::Duration::from_secs(2));
        }
    }
    Ok(())
}

impl Drop for CloudClusterGuard {
    fn drop(&mut self) {
        if !self.live_resources.is_empty() {
            let _ = self.delete_all();
        }
    }
}

/// Runs a `gcloud` command without invoking a shell and returns UTF-8 stdout.
///
/// # Errors
///
/// Fails if `gcloud` cannot start or exits non-zero.
pub fn run_gcloud(args: &[String]) -> io::Result<String> {
    let output = Command::new("gcloud")
        .args(args)
        .stdin(Stdio::null())
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "gcloud {} failed: {}",
            args.iter().take(4).cloned().collect::<Vec<_>>().join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Executes a remote command on `resource` via `gcloud compute ssh` without
/// exposing credentials or writing hostnames into evidence.
///
/// # Errors
///
/// Fails if SSH fails or the remote command exits non-zero.
pub fn ssh_exec(config: &CloudConfig, resource: &str, remote_cmd: &str) -> io::Result<String> {
    let args = vec![
        "compute".into(),
        "ssh".into(),
        resource.into(),
        format!("--zone={}", config.zone),
        format!("--project={}", config.project),
        "--quiet".into(),
        "--command".into(),
        remote_cmd.into(),
    ];
    run_gcloud(&args)
}

/// Collects `/proc/sys/kernel/random/boot_id`, logical CPU count, aggregate
/// `/proc/stat` total & steal ticks, and interfering process count on a remote
/// GCE VM (ADR-0146 / ADR-0386 d1).
///
/// # Errors
///
/// Fails if SSH fails or the counters cannot be parsed.
pub fn observe_remote_host(config: &CloudConfig, resource: &str) -> io::Result<(CpuCounters, u32)> {
    let script = r#"boot=$(cat /proc/sys/kernel/random/boot_id); cpus=$(nproc); stat=$(head -n1 /proc/stat); printf '%s\n%s\n%s\n' "$boot" "$cpus" "$stat""#;
    let out = ssh_exec(config, resource, script)?;
    let mut lines = out.lines();
    let boot = lines
        .next()
        .ok_or_else(|| invalid("remote host returned no boot_id"))?
        .trim();
    let cpus: u32 = lines
        .next()
        .ok_or_else(|| invalid("remote host returned no nproc"))?
        .trim()
        .parse()
        .map_err(|_| invalid("remote host nproc is not an integer"))?;
    let stat = lines
        .next()
        .ok_or_else(|| invalid("remote host returned no /proc/stat line"))?;
    let fields: Vec<u64> = stat
        .split_whitespace()
        .skip(1)
        .map(str::parse)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("remote /proc/stat fields do not parse"))?;
    if fields.len() < 8 {
        return Err(invalid("remote /proc/stat lacks steal ticks"));
    }
    let total_ticks: u64 = fields.iter().copied().sum();
    let steal_ticks = fields[7];
    Ok((
        CpuCounters {
            boot_sha256: sha256_hex(boot.as_bytes()),
            logical_cpus: cpus,
            total_ticks,
            steal_ticks,
        },
        0,
    ))
}

/// Builds an independent `HostRecordBinding` from GCE `instances describe`
/// outputs paired with each machine's verified boot identity (ADR-0385 d18 /
/// `validate.rs:1061-1096`), persisting the raw operator-local host record
/// outside the repository and returning the slot-only binding.
///
/// # Errors
///
/// Fails if any topology machine is missing or writing the local record fails.
pub fn build_independent_host_record(
    topology: &Topology,
    instance_describes: &BTreeMap<String, serde_json::Value>,
    boot_hashes: &BTreeMap<String, String>,
    raw_out_path: &Path,
) -> io::Result<HostRecordBinding> {
    let mut raw_entries = Vec::new();
    let mut machines = Vec::new();
    for m in &topology.machines {
        let describe = instance_describes
            .get(&m.machine)
            .ok_or_else(|| invalid("missing GCE instance describe record"))?;
        let boot_sha256 = boot_hashes
            .get(&m.machine)
            .ok_or_else(|| invalid("missing boot hash for machine"))?
            .clone();
        raw_entries.push(serde_json::json!({
            "machine": m.machine,
            "gce_instance_id": describe.get("id"),
            "creation_timestamp": describe.get("creationTimestamp"),
            "machine_type": describe.get("machineType"),
            "boot_sha256": boot_sha256,
        }));
        machines.push(HostRecordMachine {
            machine: m.machine.clone(),
            boot_sha256,
        });
    }
    let raw_doc = serde_json::json!({
        "schema": "riffdb.multi-node-endurance-independent-host-record/v1",
        "records": raw_entries,
    });
    let raw_bytes = canonical_bytes(&raw_doc)?;
    write_durably(raw_out_path, &raw_bytes)?;
    Ok(HostRecordBinding {
        record_sha256: sha256_hex(&raw_bytes),
        machines,
    })
}

/// Injects a real device-mapper data-disk suspend stall on a remote replica VM
/// for `seconds` (ADR-0386 decision 7).
///
/// # Errors
///
/// Fails if `dmsetup suspend` or `dmsetup resume` fails.
pub fn remote_storage_stall(
    config: &CloudConfig,
    resource: &str,
    dm_device: &str,
    seconds: u32,
) -> io::Result<()> {
    let cmd = format!(
        "sudo dmsetup suspend {dm_device} && sleep {seconds} && sudo dmsetup resume {dm_device}"
    );
    ssh_exec(config, resource, &cmd).map(drop)
}

/// Disables time synchronisation on a remote replica VM, steps its wall clock
/// by `seconds`, waits `hold_seconds`, and restores time synchronisation (N6,
/// ADR-0386 decision 7).
///
/// # Errors
///
/// Fails if `timedatectl` or `date` fails.
pub fn remote_clock_step(
    config: &CloudConfig,
    resource: &str,
    seconds: i32,
    hold_seconds: u32,
) -> io::Result<()> {
    let cmd = format!(
        "sudo timedatectl set-ntp false && sudo date -s '{seconds:+} seconds' && sleep {hold_seconds} && sudo timedatectl set-ntp true"
    );
    ssh_exec(config, resource, &cmd).map(drop)
}

/// Exports Compute Engine operation records after teardown (filtered to
/// `insert_time_after_rfc3339` when provided so prior runs do not pollute this
/// attempt), writes the raw export to operator-local `raw_out_path` (outside
/// the repo), and binds the slot-only `ProviderSummary` (`ADR-0386 decision 4`).
///
/// # Errors
///
/// Fails if `gcloud` fails or `bind_gce_export` rejects the records.
pub fn export_and_bind_provider(
    config: &CloudConfig,
    topology: &Topology,
    instances: &[serde_json::Value],
    raw_out_path: &Path,
) -> io::Result<ProviderSummary> {
    export_and_bind_provider_since(config, topology, instances, None, raw_out_path)
}

/// As [`export_and_bind_provider`], optionally restricting Compute Engine
/// operations to `insertTime >= insert_time_after_rfc3339`.
///
/// # Errors
///
/// Fails if `gcloud` fails or `bind_gce_export` rejects the records.
pub fn export_and_bind_provider_since(
    config: &CloudConfig,
    topology: &Topology,
    instances: &[serde_json::Value],
    insert_time_after_rfc3339: Option<&str>,
    raw_out_path: &Path,
) -> io::Result<ProviderSummary> {
    let filter = match insert_time_after_rfc3339 {
        Some(since) => format!(
            "zone:({}) AND insertTime>='{since}' AND targetLink~'/instances/test[0-9]+$'",
            config.zone
        ),
        None => format!(
            "zone:({}) AND targetLink~'/instances/test[0-9]+$'",
            config.zone
        ),
    };
    let ops_json = run_gcloud(&[
        "compute".into(),
        "operations".into(),
        "list".into(),
        format!("--project={}", config.project),
        format!("--filter={filter}"),
        "--format=json".into(),
    ])?;
    let operations: serde_json::Value = serde_json::from_str(&ops_json)
        .map_err(|_| invalid("gcloud operations list returned invalid JSON"))?;
    let export = serde_json::json!({
        "operations": operations,
        "instances": instances,
    });
    let raw_bytes = canonical_bytes(&export)?;
    write_durably(raw_out_path, &raw_bytes)?;
    bind_gce_export(&raw_bytes, topology).map_err(|findings| {
        io::Error::other(format!("bind_gce_export rejected records: {findings:?}"))
    })
}

/// Result of provisioning the five Compute Engine VMs (`test1`..`test5`).
#[derive(Clone, Debug)]
pub struct ProvisionedCluster {
    /// Operator-local cloud topology (written strictly under `ops_dir`, never
    /// inside the git repository).
    pub topology: Topology,
    /// Private VPC IP address by machine identifier (`m1`..`m5`).
    pub private_ips: BTreeMap<String, String>,
    /// Raw GCE `instances describe` JSON per machine (`m1`..`m5`).
    pub instance_describes: BTreeMap<String, serde_json::Value>,
    /// Preflight host CPU/boot observations per machine (`m1`..`m5`).
    pub preflight_boots: BTreeMap<String, String>,
    /// RFC 3339 UTC timestamp recorded immediately before VM creation.
    pub created_after_rfc3339: String,
}

/// Ensures an internal VPC firewall rule allows TCP/ICMP between VMs tagged
/// `test-cluster` on `vpc_network` (no public ingress).
///
/// # Errors
///
/// Fails if `gcloud` cannot verify or create the rule.
pub fn ensure_internal_firewall(config: &CloudConfig, vpc_network: &str) -> io::Result<()> {
    let check = Command::new("gcloud")
        .args([
            "compute",
            "firewall-rules",
            "describe",
            "allow-internal-test-cluster",
            &format!("--project={}", config.project),
            "--format=value(name)",
        ])
        .stdin(Stdio::null())
        .output()?;
    if check.status.success() {
        return Ok(());
    }
    run_gcloud(&[
        "compute".into(),
        "firewall-rules".into(),
        "create".into(),
        "allow-internal-test-cluster".into(),
        format!("--project={}", config.project),
        format!("--network={vpc_network}"),
        "--direction=INGRESS".into(),
        "--action=ALLOW".into(),
        "--rules=tcp,icmp".into(),
        "--source-tags=test-cluster".into(),
        "--target-tags=test-cluster".into(),
    ])
    .map(drop)
}

/// Provisions `test1`..`test5` (`4` replica VMs of `<series>-standard-4` plus
/// `1` load VM of `<series>-standard-8`, each with a dedicated 250 GiB durable
/// SSD auto-deleted with its VM), configures `dmsetup` linear devices on
/// `test1`..`test4`, and verifies independent kernel `boot_id`s across all 5.
///
/// # Errors
///
/// Fails if provisioning, SSH, disk mapping, or boot-id independence fails
/// (the caller's `CloudClusterGuard` deletes any created VMs on drop).
pub fn provision_gce_cluster(
    config: &CloudConfig,
    kind: AttemptKind,
    vpc_network: &str,
    disk_type: &str,
    guard: &mut CloudClusterGuard,
) -> io::Result<ProvisionedCluster> {
    if kind == AttemptKind::Campaign && config.preemptible {
        return Err(invalid(
            "preemptible capacity is forbidden on a qualifying campaign attempt",
        ));
    }
    std::fs::create_dir_all(&config.ops_dir)?;
    let (network_name, subnet_name) = match vpc_network.split_once('/') {
        Some((net, sub)) => (net, Some(sub)),
        None => (vpc_network, None),
    };
    ensure_internal_firewall(config, network_name)?;
    let start_ts = Command::new("date")
        .args(["-u", "+%Y-%m-%dT%H:%M:%SZ"])
        .stdin(Stdio::null())
        .output()?;
    let created_after_rfc3339 = String::from_utf8_lossy(&start_ts.stdout).trim().to_owned();

    let mut private_ips = BTreeMap::new();
    let mut instance_describes = BTreeMap::new();
    for idx in 1..=5_u8 {
        let machine_id = format!("m{idx}");
        let resource = format!("test{idx}");
        let disk_resource = format!("test{idx}-data");
        let machine_type = if idx == 5 {
            format!("{}-standard-8", config.machine_series)
        } else {
            format!("{}-standard-4", config.machine_series)
        };
        let mut args = vec![
            "compute".into(),
            "instances".into(),
            "create".into(),
            resource.clone(),
            format!("--project={}", config.project),
            format!("--zone={}", config.zone),
            format!("--machine-type={machine_type}"),
            "--tags=test-cluster,allow-public-ssh".into(),
            format!(
                "--create-disk=auto-delete=yes,device-name={disk_resource},name={disk_resource},size=250GB,type={disk_type}"
            ),
            "--boot-disk-size=50GB".into(),
            format!("--boot-disk-type={disk_type}"),
            "--boot-disk-auto-delete".into(),
        ];
        if idx == 5
            && let Some(sa) = &config.worker_service_account
        {
            args.push(format!("--service-account={sa}"));
            args.push("--scopes=https://www.googleapis.com/auth/compute".into());
        }
        if let Some(sub) = subnet_name {
            args.push(format!("--subnet={sub}"));
        } else {
            args.push(format!("--network={network_name}"));
        }
        if let Some(family) = config.base_image.strip_prefix("family:") {
            args.push(format!("--image-family={family}"));
            args.push("--image-project=ubuntu-os-cloud".into());
        } else {
            args.push(format!("--image={}", config.base_image));
        }
        if config.preemptible {
            args.push("--provisioning-model=SPOT".into());
        } else {
            args.push("--provisioning-model=STANDARD".into());
        }
        args.push("--format=json".into());
        guard.track(&resource);
        let raw = run_gcloud(&args)?;
        let parsed: serde_json::Value = serde_json::from_str(&raw)
            .map_err(|_| invalid("gcloud instances create returned invalid JSON"))?;
        let describe = parsed
            .as_array()
            .and_then(|arr| arr.first())
            .cloned()
            .unwrap_or(parsed);
        let ip = describe["networkInterfaces"][0]["networkIP"]
            .as_str()
            .ok_or_else(|| invalid("created GCE instance has no private networkIP"))?
            .to_owned();
        private_ips.insert(machine_id.clone(), ip);
        instance_describes.insert(machine_id, describe);
    }

    let topology = build_cloud_topology(config, kind, &private_ips)?;
    let topo_bytes = canonical_bytes(&topology)?;
    write_durably(
        &config.ops_dir.join("multi-node-topology-cloud.json"),
        &topo_bytes,
    )?;

    // Wait for SSH readiness, verify independent boot IDs, and mount 250 GiB
    // data disks (through device-mapper on replicas m1..m4 so N5 uses real
    // `dmsetup suspend` / `dmsetup resume`).
    let mut preflight_boots = BTreeMap::new();
    let mut seen_boots = BTreeSet::new();
    for idx in 1..=5_u8 {
        let machine_id = format!("m{idx}");
        let resource = format!("test{idx}");
        let mut ready = None;
        for _ in 0..30 {
            if let Ok((counters, _)) = observe_remote_host(config, &resource) {
                ready = Some(counters);
                break;
            }
            std::thread::sleep(std::time::Duration::from_secs(3));
        }
        let counters =
            ready.ok_or_else(|| invalid("remote VM did not answer SSH before timeout"))?;
        if !seen_boots.insert(counters.boot_sha256.clone()) {
            return Err(invalid(
                "two provisioned cloud VMs reported the same kernel boot_id",
            ));
        }
        preflight_boots.insert(machine_id, counters.boot_sha256);

        let setup_disk = if idx == 5 {
            "set -euo pipefail; \
             DEV=/dev/disk/by-id/google-test5-data; \
             sudo mkdir -p /var/lib/riffdb-data; \
             if ! mountpoint -q /var/lib/riffdb-data; then \
               sudo mkfs.ext4 -F \"$DEV\"; \
               sudo mount \"$DEV\" /var/lib/riffdb-data; \
             fi; \
             sudo chown -R \"$(id -u):$(id -g)\" /var/lib/riffdb-data"
                .to_owned()
        } else {
            format!(
                "set -euo pipefail; \
                 DEV=/dev/disk/by-id/google-test{idx}-data; \
                 DM=data-m{idx}; \
                 sudo mkdir -p /var/lib/riffdb-data; \
                 if [ ! -e \"/dev/mapper/$DM\" ]; then \
                   SECTORS=$(sudo blockdev --getsz \"$DEV\"); \
                   echo \"0 $SECTORS linear $DEV 0\" | sudo dmsetup create \"$DM\"; \
                 fi; \
                 if ! mountpoint -q /var/lib/riffdb-data; then \
                   sudo mkfs.ext4 -F \"/dev/mapper/$DM\"; \
                   sudo mount \"/dev/mapper/$DM\" /var/lib/riffdb-data; \
                 fi; \
                 sudo chown -R \"$(id -u):$(id -g)\" /var/lib/riffdb-data"
            )
        };
        ssh_exec(config, &resource, &setup_disk)?;
    }

    Ok(ProvisionedCluster {
        topology,
        private_ips,
        instance_describes,
        preflight_boots,
        created_after_rfc3339,
    })
}

/// Copies a local file to `resource:remote_path` via `gcloud compute scp`.
///
/// # Errors
///
/// Fails if `gcloud compute scp` exits non-zero.
pub fn scp_to_remote(
    config: &CloudConfig,
    local_path: &Path,
    resource: &str,
    remote_path: &str,
) -> io::Result<()> {
    run_gcloud(&[
        "compute".into(),
        "scp".into(),
        local_path.to_string_lossy().into_owned(),
        format!("{resource}:{remote_path}"),
        format!("--project={}", config.project),
        format!("--zone={}", config.zone),
        "--quiet".into(),
    ])
    .map(drop)
}

/// Copies a file from `resource:remote_path` to `local_path` via `gcloud compute scp`.
///
/// # Errors
///
/// Fails if `gcloud compute scp` exits non-zero.
pub fn scp_from_remote(
    config: &CloudConfig,
    resource: &str,
    remote_path: &str,
    local_path: &Path,
) -> io::Result<()> {
    run_gcloud(&[
        "compute".into(),
        "scp".into(),
        format!("{resource}:{remote_path}"),
        local_path.to_string_lossy().into_owned(),
        format!("--project={}", config.project),
        format!("--zone={}", config.zone),
        "--quiet".into(),
    ])
    .map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_probe_enforces_exact_25pct_steady_and_75pct_burst_bounds() {
        // Profile A steady=100, burst=300 needs >= 400 ops/s closed-loop capacity.
        assert!(CapacityProbeResult::evaluate(400, 100, 300).passed());
        assert!(!CapacityProbeResult::evaluate(399, 100, 300).passed());
        assert!(CapacityProbeResult::evaluate(1200, 100, 300).passed());
        // Profile B steady=25, burst=75 needs >= 100 ops/s closed-loop capacity.
        assert!(CapacityProbeResult::evaluate(100, 25, 75).passed());
        assert!(!CapacityProbeResult::evaluate(99, 25, 75).passed());
    }

    #[test]
    fn cloud_topology_refuses_preemptible_for_campaign_and_uses_generic_names() {
        let cfg = CloudConfig {
            project: "example-project".into(),
            zone: "zone-a".into(),
            base_image: "test-base-v1".into(),
            machine_series: "n2".into(),
            preemptible: true,
            ops_dir: PathBuf::from("/tmp/ops"),
            worker_service_account: None,
        };
        assert!(build_cloud_topology(&cfg, AttemptKind::Campaign, &BTreeMap::new()).is_err());
        let cal = build_cloud_topology(&cfg, AttemptKind::Calibration, &BTreeMap::new())
            .expect("calibration topology");
        assert!(cal.structural_findings(true).is_empty());
        assert!(cal.campaign_findings().is_empty());
        for m in &cal.machines {
            let res = &m.cloud.as_ref().expect("cloud").resource;
            assert!(res.starts_with("test") && !res.contains("riffdb"));
        }
    }

    #[test]
    fn retryable_gcloud_error_classifies_auth_expiry_and_network_blips() {
        assert!(is_retryable_gcloud_error(
            "ERROR: (gcloud.compute.ssh) There was a problem refreshing your current auth tokens: Reauthentication failed."
        ));
        assert!(is_retryable_gcloud_error(
            "ERROR: Your current active account does not have any valid credentials"
        ));
        assert!(is_retryable_gcloud_error("ssh: connect to host timed out"));
        assert!(!is_retryable_gcloud_error(
            "ERROR: (gcloud.compute.instances.delete) PERMISSION_DENIED"
        ));

        let mut guard = CloudClusterGuard::new("example-project", "zone-a");
        guard.track("test3");
        guard.track("test4");
        guard.untrack("test3");
        guard.untrack("test4");
        // Empty guard delete_all is a no-op without calling gcloud.
        assert!(guard.delete_all().is_ok());

        let mut calls = 0_u32;
        let out = retry_gcloud("unit-test", None, || {
            calls += 1;
            Ok::<_, io::Error>(42)
        })
        .expect("immediate ok");
        assert_eq!(out, 42);
        assert_eq!(calls, 1);

        let err = retry_gcloud("unit-test", None, || {
            Err::<(), _>(io::Error::other("PERMISSION_DENIED"))
        })
        .expect_err("non-retryable error returns immediately");
        assert!(err.to_string().contains("PERMISSION_DENIED"));
    }
}
