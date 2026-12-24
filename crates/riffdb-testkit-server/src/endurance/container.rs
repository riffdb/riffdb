//! Workstation containers for the local shake-down and the exit gate.
//!
//! The release container image is built from the candidate's three release
//! binaries with `release/container/Dockerfile`, in a build context holding
//! only those binaries and the copy helper. Each slot runs as one
//! foreground `podman run --rm -i` child: its standard output carries the
//! daemon's readiness lines, so readiness is the daemon's own ready line,
//! never a poll. Every container shares the host network namespace and
//! listens on its own loopback port; peers and clients reach it only
//! through the per-link relays, so a severed relay is a real partition.
//! Faults are signals sent through the runtime (`SIGKILL`, `SIGSTOP`,
//! `SIGCONT`); a storage stall is a process stop on a workstation, and a
//! clock step is skipped (ADR-0386 decision 5). Arguments never pass
//! through a shell.

use crate::process::{ChildExit, ChildProcessController, ChildProcessError, ChildProcessSpec};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The daemon's readiness line prefix.
pub const READY: &str = "riffdbd-ready-v1";
/// How long a daemon may take to report readiness (covers full from-scratch
/// bootstrap of a multi-GB replica late in a 24h endurance campaign).
pub const READY_TIMEOUT: Duration = Duration::from_secs(600);
/// How long a stopped or killed container may take to exit.
pub const EXIT_TIMEOUT: Duration = Duration::from_secs(60);
/// The binaries the release image carries.
pub const BINARIES: [&str; 3] = ["riffdb", "riffdbd", "riffdb-driverd"];

fn runtime_error(what: &str) -> io::Error {
    io::Error::other(format!("the container runtime failed to {what}"))
}

fn process_error(error: ChildProcessError) -> io::Error {
    io::Error::other(format!("container process: {error}"))
}

/// One machine in a five-machine cloud cluster (ADR-0386 decision 1).
#[derive(Clone, Debug)]
pub struct CloudMachine {
    /// Machine identifier (`m1`..`m5`).
    pub machine: String,
    /// Private VPC IP address of this machine.
    pub ip: IpAddr,
    /// Whether this machine is the local load/orchestrator host (`m5`).
    pub is_local: bool,
    /// Device-mapper name for `N4`/`N5` storage stalls (`data-m1`..`data-m4`), or `None` on `m5`.
    pub dm_device: Option<String>,
}

type CloudSlotRegistry = Arc<Mutex<BTreeMap<String, (String, Option<u32>)>>>;

#[derive(Clone, Debug)]
enum Backend {
    Container {
        program: PathBuf,
        is_podman: bool,
    },
    CloudSsh {
        machines: BTreeMap<String, CloudMachine>,
        relay_bind_ip: IpAddr,
        ssh_key: PathBuf,
        ssh_user: String,
        bin_dir: PathBuf,
        remote_root: PathBuf,
        /// Maps running container/slot name -> `(machine_id, Option<local_pid>)`.
        slots: CloudSlotRegistry,
    },
}

/// The execution runtime (local workstation container or multi-VM cloud SSH).
#[derive(Clone, Debug)]
pub struct Runtime {
    backend: Backend,
}

impl Runtime {
    /// Finds `podman` on the path.
    ///
    /// # Errors
    ///
    /// Fails if `podman` is not runnable.
    pub fn podman() -> io::Result<Self> {
        let runtime = Self {
            backend: Backend::Container {
                program: PathBuf::from("podman"),
                is_podman: true,
            },
        };
        runtime.run(&["--version".into()], "report its version")?;
        Ok(runtime)
    }

    /// Finds `podman` or falls back to `docker` on the path.
    ///
    /// # Errors
    ///
    /// Fails if neither container runtime is runnable.
    pub fn detect() -> io::Result<Self> {
        if let Ok(runtime) = Self::podman() {
            return Ok(runtime);
        }
        let docker = Self {
            backend: Backend::Container {
                program: PathBuf::from("docker"),
                is_podman: false,
            },
        };
        docker.run(&["--version".into()], "report its version")?;
        Ok(docker)
    }

    /// Constructs a multi-VM cloud SSH runtime running from the load VM (`m5`).
    #[must_use]
    pub fn cloud_ssh(
        machines: BTreeMap<String, CloudMachine>,
        relay_bind_ip: IpAddr,
        ssh_key: PathBuf,
        ssh_user: String,
        bin_dir: PathBuf,
        remote_root: PathBuf,
    ) -> Self {
        Self {
            backend: Backend::CloudSsh {
                machines,
                relay_bind_ip,
                ssh_key,
                ssh_user,
                bin_dir,
                remote_root,
                slots: Arc::new(Mutex::new(BTreeMap::new())),
            },
        }
    }

    /// Whether this runtime targets separate cloud VMs over SSH.
    #[must_use]
    pub const fn is_cloud(&self) -> bool {
        matches!(self.backend, Backend::CloudSsh { .. })
    }

    /// The IP address that client/peer relays bind on (`127.0.0.1` locally, `m5`'s private IP in cloud).
    #[must_use]
    pub const fn relay_bind_ip(&self) -> IpAddr {
        match &self.backend {
            Backend::Container { .. } => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Backend::CloudSsh { relay_bind_ip, .. } => *relay_bind_ip,
        }
    }

    /// Private IP address of `machine` (`127.0.0.1` locally).
    #[must_use]
    pub fn machine_ip(&self, machine: &str) -> IpAddr {
        match &self.backend {
            Backend::Container { .. } => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Backend::CloudSsh { machines, .. } => machines
                .get(machine)
                .map_or(IpAddr::V4(Ipv4Addr::LOCALHOST), |m| m.ip),
        }
    }

    /// All distinct machine private IPs (empty in local container mode).
    #[must_use]
    pub fn cloud_ips(&self) -> Vec<IpAddr> {
        match &self.backend {
            Backend::Container { .. } => Vec::new(),
            Backend::CloudSsh { machines, .. } => machines.values().map(|m| m.ip).collect(),
        }
    }

    /// Remote root directory for cloud node data/config/secrets, or `None` locally.
    #[must_use]
    pub fn cloud_remote_root(&self) -> Option<&Path> {
        match &self.backend {
            Backend::Container { .. } => None,
            Backend::CloudSsh { remote_root, .. } => Some(remote_root.as_path()),
        }
    }

    /// Device-mapper device name for `machine`, if any.
    #[must_use]
    pub fn machine_dm_device(&self, machine: &str) -> Option<String> {
        match &self.backend {
            Backend::Container { .. } => None,
            Backend::CloudSsh { machines, .. } => {
                machines.get(machine).and_then(|m| m.dm_device.clone())
            }
        }
    }

    fn ssh_args(&self, ip: IpAddr) -> io::Result<Vec<OsString>> {
        let Backend::CloudSsh {
            ssh_key, ssh_user, ..
        } = &self.backend
        else {
            return Err(runtime_error("ssh_args called on container runtime"));
        };
        Ok(vec![
            "-i".into(),
            ssh_key.clone().into(),
            "-o".into(),
            "BatchMode=yes".into(),
            "-o".into(),
            "StrictHostKeyChecking=no".into(),
            "-o".into(),
            "UserKnownHostsFile=/dev/null".into(),
            "-o".into(),
            "LogLevel=ERROR".into(),
            "-o".into(),
            "ConnectTimeout=15".into(),
            "-o".into(),
            "ServerAliveInterval=15".into(),
            "-o".into(),
            "ServerAliveCountMax=4".into(),
            format!("{ssh_user}@{ip}").into(),
        ])
    }

    /// Runs a command on `machine` (locally if `is_local`, over internal VPC SSH otherwise).
    ///
    /// # Errors
    ///
    /// Fails if the machine is unknown or the command exits non-zero.
    pub fn exec_on_machine(&self, machine: &str, cmd: &str) -> io::Result<String> {
        let Backend::CloudSsh { machines, .. } = &self.backend else {
            return Err(runtime_error("exec_on_machine called on container runtime"));
        };
        let target = machines
            .get(machine)
            .ok_or_else(|| runtime_error("find cloud machine"))?;
        let output = if target.is_local {
            Command::new("bash")
                .args(["-lc", cmd])
                .stdin(Stdio::null())
                .output()?
        } else {
            let mut args = self.ssh_args(target.ip)?;
            args.push(cmd.into());
            Command::new("ssh")
                .args(&args)
                .stdin(Stdio::null())
                .output()?
        };
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(io::Error::other(format!(
                "remote command on {machine} failed: {}",
                stderr.trim()
            )));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    /// Synchronises local directory `local_dir` to `remote_dir` on `machine`
    /// (no-op if `machine` is local and paths are identical).
    ///
    /// # Errors
    ///
    /// Fails if archiving or SSH transfer fails.
    pub fn sync_dir_to_machine(
        &self,
        machine: &str,
        local_dir: &Path,
        remote_dir: &Path,
    ) -> io::Result<()> {
        let Backend::CloudSsh { machines, .. } = &self.backend else {
            return Ok(());
        };
        let target = machines
            .get(machine)
            .ok_or_else(|| runtime_error("find cloud machine for sync"))?;
        if target.is_local {
            if local_dir != remote_dir {
                fs::create_dir_all(remote_dir)?;
                let status = Command::new("cp")
                    .args(["-a"])
                    .arg(format!("{}/.", local_dir.display()))
                    .arg(remote_dir)
                    .stdin(Stdio::null())
                    .status()?;
                if !status.success() {
                    return Err(runtime_error("copy local cloud directory"));
                }
            }
            return Ok(());
        }
        let remote_str = remote_dir.to_string_lossy();
        let tar_out = Command::new("tar")
            .args(["-C"])
            .arg(local_dir)
            .args(["-cf", "-", "."])
            .stdin(Stdio::null())
            .output()?;
        if !tar_out.status.success() {
            return Err(runtime_error("pack directory for remote sync"));
        }
        let mut args = self.ssh_args(target.ip)?;
        args.push(format!("mkdir -p '{remote_str}' && tar -C '{remote_str}' -xf -").into());
        let mut child = Command::new("ssh")
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            use std::io::Write as _;
            stdin.write_all(&tar_out.stdout)?;
        }
        let out = child.wait_with_output()?;
        if !out.status.success() {
            return Err(io::Error::other(format!(
                "sync to {machine} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }

    /// Synchronises `secrets_dir` to all machines in the cloud cluster (used after `T1` leaf renewal).
    ///
    /// # Errors
    ///
    /// Fails if syncing to any live machine fails.
    pub fn sync_secrets_all(&self, local_secrets: &Path, remote_secrets: &Path) -> io::Result<()> {
        let Backend::CloudSsh { machines, .. } = &self.backend else {
            return Ok(());
        };
        for machine in machines.keys() {
            let _ = self.sync_dir_to_machine(machine, local_secrets, remote_secrets);
        }
        Ok(())
    }

    /// Runs `riffdb capability bootstrap` over loopback `127.0.0.1:{port}` on
    /// `machine` and writes the issued bearer credential to `local_cred_out`.
    ///
    /// # Errors
    ///
    /// Fails if bootstrap fails or does not report `"created"`.
    pub fn bootstrap_loopback(
        &self,
        machine: &str,
        port: u16,
        remote_ca_pem: &Path,
        audience: &str,
        lifetime_seconds: &str,
        local_cred_out: &Path,
    ) -> io::Result<String> {
        let Backend::CloudSsh { bin_dir, .. } = &self.backend else {
            return Err(runtime_error("bootstrap_loopback on container runtime"));
        };
        let remote_cred = format!("/tmp/riffdb-bootstrap-{port}.cred");
        let riffdb_bin = bin_dir.join("riffdb");
        let cmd = format!(
            "rm -f '{remote_cred}' && '{bin}' --output json --endpoint 'https://127.0.0.1:{port}' --tls-trust-root '{ca}' capability bootstrap --operator --audience '{audience}' --lifetime-seconds '{lifetime_seconds}' --bearer-output '{remote_cred}'",
            bin = riffdb_bin.display(),
            ca = remote_ca_pem.display(),
        );
        let out = self.exec_on_machine(machine, &cmd)?;
        let cred_text = self.exec_on_machine(
            machine,
            &format!("cat '{remote_cred}' && rm -f '{remote_cred}'"),
        )?;
        fs::write(local_cred_out, cred_text.as_bytes())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(local_cred_out, fs::Permissions::from_mode(0o600))?;
        }
        Ok(out)
    }

    /// Injects a real `dmsetup suspend`/`resume` storage stall on `machine`.
    ///
    /// # Errors
    ///
    /// Fails if `machine` has no device-mapper device or `dmsetup` fails.
    pub fn cloud_storage_stall(&self, machine: &str, seconds: u32) -> io::Result<()> {
        let dm = self
            .machine_dm_device(machine)
            .ok_or_else(|| runtime_error("find device-mapper data device for storage stall"))?;
        self.exec_on_machine(
            machine,
            &format!(
                "sudo dmsetup suspend '{dm}' && sleep {seconds} && sudo dmsetup resume '{dm}'"
            ),
        )
        .map(drop)
    }

    /// Steps wall clock on `machine` (`N6`), holds for `hold_seconds`, and
    /// re-enables NTP time synchronisation.
    ///
    /// # Errors
    ///
    /// Fails if `timedatectl`/`date` fails or `machine` is the local load host.
    pub fn cloud_clock_step(
        &self,
        machine: &str,
        seconds: i32,
        hold_seconds: u32,
    ) -> io::Result<()> {
        let Backend::CloudSsh { machines, .. } = &self.backend else {
            return Err(runtime_error("cloud_clock_step on container runtime"));
        };
        let target = machines
            .get(machine)
            .ok_or_else(|| runtime_error("find cloud machine for clock step"))?;
        if target.is_local {
            return Err(runtime_error("clock step is forbidden on the load machine"));
        }
        self.exec_on_machine(
            machine,
            &format!(
                "sudo timedatectl set-ntp false && sudo date -s '{seconds:+} seconds' && sleep {hold_seconds} && sudo timedatectl set-ntp true"
            ),
        )
        .map(drop)
    }

    /// Wipes a slot's data directory on `machine` (for `K4`/`K5` rejoin).
    ///
    /// # Errors
    ///
    /// Fails if the wipe fails.
    pub fn wipe_slot_data(&self, machine: &str, remote_data_dir: &Path) -> io::Result<()> {
        let dir = remote_data_dir.to_string_lossy();
        self.exec_on_machine(machine, &format!("rm -rf '{dir}' && mkdir -p '{dir}'"))
            .map(drop)
    }

    /// Returns whether `remote_path` exists on `machine`.
    #[must_use]
    pub fn remote_path_exists(&self, machine: &str, remote_path: &Path) -> bool {
        let p = remote_path.to_string_lossy();
        self.exec_on_machine(machine, &format!("test -e '{p}'"))
            .is_ok()
    }

    /// Prepares `shakedown-b4-corrupt` and `shakedown-b4-incomplete` inside
    /// `remote_backups_dir` on `machine` for scenario `B4`.
    ///
    /// # Errors
    ///
    /// Fails if the backup copy or byte flip fails.
    pub fn prepare_b4_backups(
        &self,
        machine: &str,
        remote_backups_dir: &Path,
        source_backup: &str,
    ) -> io::Result<()> {
        let b = remote_backups_dir.to_string_lossy();
        let cmd = format!(
            "set -euo pipefail; rm -rf '{b}/shakedown-b4-corrupt' '{b}/shakedown-b4-incomplete'; \
             mkdir -p '{b}/shakedown-b4-incomplete'; \
             cp -a '{b}/{source_backup}' '{b}/shakedown-b4-corrupt'; \
             python3 -c \"import os, pathlib; d=pathlib.Path('{b}/shakedown-b4-corrupt'); \
             f=next(p for p in sorted(d.iterdir()) if p.is_file()); \
             data=bytearray(f.read_bytes()); data[0]^=0xff; f.write_bytes(data)\""
        );
        self.exec_on_machine(machine, &cmd).map(drop)
    }

    /// Cleans up `B4` scratch backup directories on `machine`.
    pub fn cleanup_b4_backups(&self, machine: &str, remote_backups_dir: &Path) {
        let b = remote_backups_dir.to_string_lossy();
        let _ = self.exec_on_machine(
            machine,
            &format!("rm -rf '{b}/shakedown-b4-corrupt' '{b}/shakedown-b4-incomplete'"),
        );
    }

    /// Observes `(rss_bytes, data_bytes, backup_bytes)` for `name` on `machine`.
    #[must_use]
    pub fn observe_cloud_slot(
        &self,
        machine: &str,
        name: &str,
        remote_data_dir: &Path,
    ) -> (Option<u64>, u64, u64) {
        let d = remote_data_dir.to_string_lossy();
        let pidfile = format!("/tmp/riffdb-{name}.pid");
        let cmd = format!(
            "pid=$(cat '{pidfile}' 2>/dev/null || true); \
             rss=''; if [ -n \"$pid\" ] && [ -r \"/proc/$pid/status\" ]; then \
               rss=$(awk '/^VmRSS:/ {{print $2 * 1024}}' \"/proc/$pid/status\" 2>/dev/null || true); \
             fi; \
             db=$(du -sb '{d}' 2>/dev/null | awk '{{print $1}}'); \
             bk=$(du -sb '{d}/backups' 2>/dev/null | awk '{{print $1}}'); \
             printf '%s\\n%s\\n%s\\n' \"$rss\" \"${{db:-0}}\" \"${{bk:-0}}\""
        );
        let Ok(out) = self.exec_on_machine(machine, &cmd) else {
            return (None, 0, 0);
        };
        let mut lines = out.lines();
        let rss = lines.next().and_then(|s| s.trim().parse::<u64>().ok());
        let data_bytes = lines
            .next()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let backup_bytes = lines
            .next()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        (rss, data_bytes, backup_bytes)
    }

    /// Observes `/proc/sys/kernel/random/boot_id` and `/proc/stat` CPU counters on `machine`.
    ///
    /// # Errors
    ///
    /// Fails if SSH or `/proc` parsing fails.
    pub fn observe_cloud_host(&self, machine: &str) -> io::Result<super::host::CpuCounters> {
        let out = self.exec_on_machine(
            machine,
            r#"boot=$(cat /proc/sys/kernel/random/boot_id); cpus=$(nproc); stat=$(head -n1 /proc/stat); printf '%s\n%s\n%s\n' "$boot" "$cpus" "$stat""#,
        )?;
        let mut lines = out.lines();
        let boot = lines
            .next()
            .ok_or_else(|| runtime_error("read remote boot_id"))?
            .trim();
        let cpus: u32 = lines
            .next()
            .ok_or_else(|| runtime_error("read remote nproc"))?
            .trim()
            .parse()
            .map_err(|_| runtime_error("parse remote nproc"))?;
        let stat = lines
            .next()
            .ok_or_else(|| runtime_error("read remote /proc/stat"))?;
        let fields: Vec<u64> = stat
            .split_whitespace()
            .skip(1)
            .map(str::parse)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| runtime_error("parse remote /proc/stat"))?;
        if fields.len() < 8 {
            return Err(runtime_error("parse remote /proc/stat steal ticks"));
        }
        Ok(super::host::CpuCounters {
            boot_sha256: super::sha256_hex(boot.as_bytes()),
            logical_cpus: cpus,
            total_ticks: fields.iter().copied().sum(),
            steal_ticks: fields[7],
        })
    }

    fn run(&self, args: &[OsString], what: &str) -> io::Result<String> {
        let Backend::Container { program, .. } = &self.backend else {
            return Ok(String::new());
        };
        let output = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() {
            return Err(runtime_error(what));
        }
        let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
        super::truncate(&mut text, 4096);
        Ok(text.trim().to_owned())
    }

    /// Builds the release image from `binaries` (holding the three release
    /// binaries) with the repository's Dockerfile, tagged `tag`; returns
    /// the image identifier. No-op in cloud SSH mode.
    ///
    /// # Errors
    ///
    /// Fails if a binary is missing or the build fails.
    pub fn build_image(
        &self,
        repository: &Path,
        binaries: &Path,
        context: &Path,
        tag: &str,
    ) -> io::Result<String> {
        if self.is_cloud() {
            return Ok("cloud-native".into());
        }
        let target = context.join("target/release");
        let helper = context.join("release/container");
        fs::create_dir_all(&target)?;
        fs::create_dir_all(&helper)?;
        for binary in BINARIES {
            fs::copy(binaries.join(binary), target.join(binary))?;
        }
        fs::copy(
            repository.join("release/container/copy-protected"),
            helper.join("copy-protected"),
        )?;
        fs::copy(
            repository.join("release/container/Dockerfile"),
            context.join("Dockerfile"),
        )?;
        self.run(
            &[
                "build".into(),
                "-q".into(),
                "-f".into(),
                context.join("Dockerfile").into(),
                "-t".into(),
                tag.into(),
                context.into(),
            ],
            "build the release image",
        )
    }

    /// Removes an image; absent images are not an error.
    pub fn remove_image(&self, tag: &str) {
        if !self.is_cloud() {
            let _ = self.run(&["rmi".into(), "-f".into(), tag.into()], "remove the image");
        }
    }

    /// Sends `signal` to a container or cloud daemon process.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses.
    pub fn signal(&self, name: &str, signal: &str) -> io::Result<()> {
        match &self.backend {
            Backend::Container { .. } => self
                .run(
                    &["kill".into(), "--signal".into(), signal.into(), name.into()],
                    "signal the container",
                )
                .map(drop),
            Backend::CloudSsh { slots, .. } => {
                let entry = slots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(name)
                    .cloned()
                    .ok_or_else(|| runtime_error("find running cloud slot for signal"))?;
                let pidfile = format!("/tmp/riffdb-{name}.pid");
                self.exec_on_machine(
                    &entry.0,
                    &format!("pid=$(cat '{pidfile}') && kill -s {signal} \"$pid\""),
                )
                .map(drop)
            }
        }
    }

    /// Stops a container or cloud daemon with `SIGTERM` and a grace period.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses.
    pub fn stop(&self, name: &str) -> io::Result<()> {
        match &self.backend {
            Backend::Container { .. } => self
                .run(
                    &["stop".into(), "-t".into(), "30".into(), name.into()],
                    "stop the container",
                )
                .map(drop),
            Backend::CloudSsh { slots, .. } => {
                let entry = slots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(name)
                    .cloned();
                if let Some((machine, _)) = entry {
                    let pidfile = format!("/tmp/riffdb-{name}.pid");
                    let _ = self.exec_on_machine(
                        &machine,
                        &format!(
                            "if [ -f '{pidfile}' ]; then pid=$(cat '{pidfile}'); kill -TERM \"$pid\" 2>/dev/null || true; fi"
                        ),
                    );
                }
                Ok(())
            }
        }
    }

    /// Force-removes a container or cleans up a cloud pidfile; absent entries are not an error.
    pub fn remove(&self, name: &str) {
        match &self.backend {
            Backend::Container { .. } => {
                let _ = self.run(
                    &["rm".into(), "-f".into(), "--ignore".into(), name.into()],
                    "remove the container",
                );
            }
            Backend::CloudSsh { slots, .. } => {
                let entry = slots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(name);
                if let Some((machine, _)) = entry {
                    let pidfile = format!("/tmp/riffdb-{name}.pid");
                    let _ = self.exec_on_machine(
                        &machine,
                        &format!(
                            "if [ -f '{pidfile}' ]; then pid=$(cat '{pidfile}'); kill -9 \"$pid\" 2>/dev/null || true; rm -f '{pidfile}'; fi"
                        ),
                    );
                }
            }
        }
    }

    /// The host process identifier of a running container's or cloud daemon.
    ///
    /// # Errors
    ///
    /// Fails if the container is not running.
    pub fn pid(&self, name: &str) -> io::Result<u32> {
        match &self.backend {
            Backend::Container { .. } => self
                .run(
                    &[
                        "inspect".into(),
                        "--format".into(),
                        "{{.State.Pid}}".into(),
                        name.into(),
                    ],
                    "inspect the container",
                )?
                .parse()
                .map_err(|_| runtime_error("report a process identifier")),
            Backend::CloudSsh { slots, .. } => {
                let entry = slots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(name)
                    .cloned()
                    .ok_or_else(|| runtime_error("find cloud slot pid"))?;
                if let Some(pid) = entry.1 {
                    return Ok(pid);
                }
                let pidfile = format!("/tmp/riffdb-{name}.pid");
                self.exec_on_machine(&entry.0, &format!("cat '{pidfile}'"))?
                    .trim()
                    .parse()
                    .map_err(|_| runtime_error("parse remote daemon pid"))
            }
        }
    }
}

/// One slot's container or cloud daemon definition.
#[derive(Clone, Debug)]
pub struct ContainerSpec {
    /// The container/slot process name.
    pub name: String,
    /// The image (unused in cloud SSH mode).
    pub image: String,
    /// The directory mounted read-only at `/etc/riffdb` (or synced in cloud mode).
    pub config: PathBuf,
    /// The directory mounted read-only at `/run/secrets` (or synced in cloud mode).
    pub secrets: PathBuf,
    /// The directory mounted at `/var/lib/riffdb/data` (or used on the VM in cloud mode).
    pub data: PathBuf,
    /// Whether the daemon starts in follower mode.
    pub follower: bool,
    /// Target cloud machine (`m1`..`m5`), or `None` for local containers / load-local companions.
    pub machine: Option<String>,
    /// Optional loopback MCP port to forward over SSH (`-L 127.0.0.1:port:127.0.0.1:port`).
    pub mcp_port: Option<u16>,
    /// Cloud-mode remote config/secrets/data roots (relative to `remote_root`).
    pub cloud_paths: Option<(PathBuf, PathBuf, PathBuf)>,
}

impl ContainerSpec {
    fn arguments(&self, is_podman: bool) -> Vec<OsString> {
        let volume = |host: &Path, guest: &str, mode: &str| {
            let mut spec = OsString::from(host);
            if is_podman {
                spec.push(format!(":{guest}:{mode}"));
            } else {
                let docker_mode = mode.trim_end_matches(",z").trim_end_matches('z');
                if docker_mode.is_empty() {
                    spec.push(format!(":{guest}"));
                } else {
                    spec.push(format!(":{guest}:{docker_mode}"));
                }
            }
            spec
        };
        let mut args: Vec<OsString> = vec![
            "run".into(),
            "--rm".into(),
            "-i".into(),
            "--name".into(),
            self.name.clone().into(),
            "--network".into(),
            "host".into(),
            "--read-only".into(),
        ];
        if is_podman {
            args.push("--userns=keep-id:uid=65532,gid=65532".into());
        }
        args.extend([
            "--user".into(),
            "65532:65532".into(),
            "-v".into(),
            volume(&self.config, "/etc/riffdb", "ro,z"),
            "-v".into(),
            volume(&self.secrets, "/run/secrets", "ro,z"),
            "-v".into(),
            volume(&self.data, "/var/lib/riffdb/data", "z"),
            self.image.clone().into(),
            "riffdbd".into(),
            "--config".into(),
            "/etc/riffdb/riffdbd.toml".into(),
        ]);
        if self.follower {
            args.extend(["--mode".into(), "follower".into()]);
        }
        args
    }
}

/// One running slot container.
pub struct Container {
    spec: ContainerSpec,
    child: ChildProcessController,
    ready: String,
}

impl Container {
    /// Starts the container and waits for the daemon's ready line.
    ///
    /// # Errors
    ///
    /// Fails if the runtime cannot start it or readiness does not arrive.
    pub fn start(runtime: &Runtime, spec: ContainerSpec) -> io::Result<Self> {
        runtime.remove(&spec.name);
        match &runtime.backend {
            Backend::Container { program, is_podman } => {
                let mut process = ChildProcessSpec::new(program).map_err(io::Error::other)?;
                for arg in spec.arguments(*is_podman) {
                    process = process.arg(arg).map_err(io::Error::other)?;
                }
                let mut child = ChildProcessController::spawn(&process).map_err(process_error)?;
                match child.wait_for_readiness(READY, READY_TIMEOUT) {
                    Ok(ready) => Ok(Self { spec, child, ready }),
                    Err(error) => {
                        runtime.remove(&spec.name);
                        let _ = child.kill(EXIT_TIMEOUT);
                        Err(process_error(error))
                    }
                }
            }
            Backend::CloudSsh {
                machines,
                bin_dir,
                slots,
                ..
            } => {
                let machine_id = spec
                    .machine
                    .clone()
                    .or_else(|| {
                        machines
                            .values()
                            .find(|m| m.is_local)
                            .map(|m| m.machine.clone())
                    })
                    .ok_or_else(|| runtime_error("resolve cloud machine for slot"))?;
                let target = machines
                    .get(&machine_id)
                    .ok_or_else(|| runtime_error("find cloud machine for slot"))?;
                let (remote_cfg, remote_sec, remote_data) =
                    spec.cloud_paths.clone().unwrap_or_else(|| {
                        (spec.config.clone(), spec.secrets.clone(), spec.data.clone())
                    });
                runtime.sync_dir_to_machine(&machine_id, &spec.config, &remote_cfg)?;
                runtime.sync_dir_to_machine(&machine_id, &spec.secrets, &remote_sec)?;
                let data_str = remote_data.to_string_lossy();
                runtime.exec_on_machine(&machine_id, &format!("mkdir -p '{data_str}'"))?;
                let pidfile = format!("/tmp/riffdb-{}.pid", spec.name);
                let errfile = format!("/tmp/riffdb-{}.stderr", spec.name);
                let riffdbd = bin_dir.join("riffdbd");
                let cfg_file = remote_cfg.join("riffdbd.toml");
                let mut child = if target.is_local {
                    let mut process = ChildProcessSpec::new("bash").map_err(io::Error::other)?;
                    process = process
                        .arg("-c")
                        .map_err(io::Error::other)?
                        .arg("echo $$ > \"$1\"; err=\"$2\"; shift 2; exec \"$@\" 2>>\"$err\"")
                        .map_err(io::Error::other)?
                        .arg("_")
                        .map_err(io::Error::other)?
                        .arg(&pidfile)
                        .map_err(io::Error::other)?
                        .arg(&errfile)
                        .map_err(io::Error::other)?
                        .arg(&riffdbd)
                        .map_err(io::Error::other)?
                        .arg("--config")
                        .map_err(io::Error::other)?
                        .arg(&cfg_file)
                        .map_err(io::Error::other)?;
                    if spec.follower {
                        process = process
                            .arg("--mode")
                            .map_err(io::Error::other)?
                            .arg("follower")
                            .map_err(io::Error::other)?;
                    }
                    ChildProcessController::spawn(&process).map_err(process_error)?
                } else {
                    let mut ssh_args = runtime.ssh_args(target.ip)?;
                    if let Some(mcp_port) = spec.mcp_port {
                        // Insert -L before user@ip (last element) so H1..H4 reach
                        // remote loopback MCP without changing product config.
                        let user_host =
                            ssh_args.pop().ok_or_else(|| runtime_error("ssh target"))?;
                        ssh_args.push("-L".into());
                        ssh_args.push(format!("127.0.0.1:{mcp_port}:127.0.0.1:{mcp_port}").into());
                        ssh_args.push(user_host);
                    }
                    let follower_arg = if spec.follower {
                        " --mode follower"
                    } else {
                        ""
                    };
                    let remote_cmd = format!(
                        "'{bin}' --config '{cfg}'{follower_arg} 2>>'{errfile}' & PID=$!; echo \"$PID\" > '{pidfile}.tmp' && mv -f '{pidfile}.tmp' '{pidfile}'; wait \"$PID\"; exit $?",
                        bin = riffdbd.display(),
                        cfg = cfg_file.display(),
                    );
                    ssh_args.push(remote_cmd.into());
                    let mut process = ChildProcessSpec::new("ssh").map_err(io::Error::other)?;
                    for arg in ssh_args {
                        process = process.arg(arg).map_err(io::Error::other)?;
                    }
                    ChildProcessController::spawn(&process).map_err(process_error)?
                };
                slots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(spec.name.clone(), (machine_id, None));
                match child.wait_for_readiness(READY, READY_TIMEOUT) {
                    Ok(ready) => Ok(Self { spec, child, ready }),
                    Err(error) => {
                        runtime.remove(&spec.name);
                        let _ = child.kill(EXIT_TIMEOUT);
                        Err(process_error(error))
                    }
                }
            }
        }
    }

    /// The ready line's length, as evidence that readiness was observed;
    /// the line itself is never copied into evidence.
    #[must_use]
    pub fn ready_len(&self) -> usize {
        self.ready.len()
    }

    /// The container's specification.
    #[must_use]
    pub const fn spec(&self) -> &ContainerSpec {
        &self.spec
    }

    /// `SIGKILL`s the daemon and waits for the container to exit.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses or the exit is not observed.
    pub fn kill(mut self, runtime: &Runtime) -> io::Result<ChildExit> {
        runtime.signal(&self.spec.name, "KILL")?;
        let exit = self
            .child
            .wait_for_exit(EXIT_TIMEOUT)
            .map_err(process_error)?;
        runtime.remove(&self.spec.name);
        Ok(exit)
    }

    /// Stops the daemon with `SIGTERM` and waits for its exit.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses or the exit is not observed.
    pub fn stop(mut self, runtime: &Runtime) -> io::Result<ChildExit> {
        runtime.stop(&self.spec.name)?;
        let exit = self
            .child
            .wait_for_exit(EXIT_TIMEOUT)
            .map_err(process_error)?;
        runtime.remove(&self.spec.name);
        Ok(exit)
    }
}

/// Bytes under `root`, walking at most `max_entries` entries; symbolic
/// links are not followed.
#[must_use]
pub fn directory_bytes(root: &Path, max_entries: usize) -> u64 {
    let mut total = 0_u64;
    let mut stack = vec![root.to_path_buf()];
    let mut seen = 0_usize;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            seen += 1;
            if seen > max_entries {
                return total;
            }
            let Ok(meta) = entry.path().symlink_metadata() else {
                continue;
            };
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

/// A process's resident set size in bytes, from `/proc/<pid>/status`.
#[must_use]
pub fn resident_bytes(pid: u32) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    kib.checked_mul(1024)
}
