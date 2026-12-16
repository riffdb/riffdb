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
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

/// The daemon's readiness line prefix.
pub const READY: &str = "riffdbd-ready-v1";
/// How long a daemon may take to report readiness.
pub const READY_TIMEOUT: Duration = Duration::from_secs(180);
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

/// The container runtime.
#[derive(Clone, Debug)]
pub struct Runtime {
    program: PathBuf,
    is_podman: bool,
}

impl Runtime {
    /// Finds `podman` on the path.
    ///
    /// # Errors
    ///
    /// Fails if `podman` is not runnable.
    pub fn podman() -> io::Result<Self> {
        let runtime = Self {
            program: PathBuf::from("podman"),
            is_podman: true,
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
            program: PathBuf::from("docker"),
            is_podman: false,
        };
        docker.run(&["--version".into()], "report its version")?;
        Ok(docker)
    }

    fn run(&self, args: &[OsString], what: &str) -> io::Result<String> {
        let output = Command::new(&self.program)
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
    /// the image identifier.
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
        let _ = self.run(&["rmi".into(), "-f".into(), tag.into()], "remove the image");
    }

    /// Sends `signal` to a container.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses.
    pub fn signal(&self, name: &str, signal: &str) -> io::Result<()> {
        self.run(
            &["kill".into(), "--signal".into(), signal.into(), name.into()],
            "signal the container",
        )
        .map(drop)
    }

    /// Stops a container with `SIGTERM` and a grace period.
    ///
    /// # Errors
    ///
    /// Fails if the runtime refuses.
    pub fn stop(&self, name: &str) -> io::Result<()> {
        self.run(
            &["stop".into(), "-t".into(), "30".into(), name.into()],
            "stop the container",
        )
        .map(drop)
    }

    /// Force-removes a container; absent containers are not an error.
    pub fn remove(&self, name: &str) {
        let _ = self.run(
            &["rm".into(), "-f".into(), "--ignore".into(), name.into()],
            "remove the container",
        );
    }

    /// The host process identifier of a running container's daemon.
    ///
    /// # Errors
    ///
    /// Fails if the container is not running.
    pub fn pid(&self, name: &str) -> io::Result<u32> {
        self.run(
            &[
                "inspect".into(),
                "--format".into(),
                "{{.State.Pid}}".into(),
                name.into(),
            ],
            "inspect the container",
        )?
        .parse()
        .map_err(|_| runtime_error("report a process identifier"))
    }
}

/// One slot's container definition.
#[derive(Clone, Debug)]
pub struct ContainerSpec {
    /// The container name.
    pub name: String,
    /// The image.
    pub image: String,
    /// The directory mounted read-only at `/etc/riffdb`.
    pub config: PathBuf,
    /// The directory mounted read-only at `/run/secrets`.
    pub secrets: PathBuf,
    /// The directory mounted at `/var/lib/riffdb/data`.
    pub data: PathBuf,
    /// Whether the daemon starts in follower mode.
    pub follower: bool,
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
        let mut process = ChildProcessSpec::new(&runtime.program).map_err(io::Error::other)?;
        for arg in spec.arguments(runtime.is_podman) {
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
