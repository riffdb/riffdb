#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! F-68 (`ADR-0376`): `scripts/release-source-upgrade --config-root` replaces
//! only the binaries before 1.0 (`ADR-0399` decisions 4 and 7), and it must
//! restore the previous binaries on every failure: a candidate that never
//! becomes ready, a pid that stops being the predecessor riffdbd, and a
//! predecessor that does not stop in time. No failure may leave a pid file
//! naming a process that is not running (`AFC-014`).
//!
//! The real script runs against test doubles for `riffdbd` and `riffdb`. The
//! daemon doubles re-execute themselves with `argv[0] = riffdbd`, so the
//! script's `/proc/<pid>/cmdline` identity check passes on its own terms and
//! the stop, rollback and restart code is really reached. They block on a
//! private FIFO instead of sleeping and record every start and signal in
//! `<state>/events`. Each double holds the write end of `<state>/lifeline`, so
//! the fixture's drop can wait until every double has gone.

// req: AFC-014, REC-001

use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const PREDECESSOR_MARKER: &str = "PREDECESSOR_MARKER";
const CANDIDATE_MARKER: &str = "CANDIDATE_MARKER";

const DAEMON_DOUBLE_PREAMBLE: &str = r#"#!/usr/bin/env bash
# @MARKER@
if [[ "${F68_STUB_REEXEC:-}" != 1 ]]; then
    export F68_STUB_REEXEC=1
    exec -a riffdbd bash "$0" "$@"
fi
unset F68_STUB_REEXEC
state="$F68_STATE"
role=@ROLE@
exec 9>"$state/lifeline"
mkfifo "$state/block.$$"
exec 3<>"$state/block.$$"
log() { printf '%s %s %s\n' "$role" "$1" "$$" >>"$state/events"; }
park() { while :; do read -r _ <&3 || :; done; }
ready() { printf 'riffdbd-ready-v1\tok\n'; }
log start
"#;

/// Exits cleanly on SIGTERM.
const GRACEFUL: &str = "trap 'log term; exit 0' TERM\nready\npark\n";
/// Ignores SIGTERM and keeps serving.
const IGNORES_TERM: &str = "trap 'log term-ignored' TERM\nready\npark\n";
/// Starts shutting down on SIGTERM but exits only when `SLEEP_RELEASES_AFTER_ROLLBACK`
/// releases it, that is after the stop timeout has expired and the binaries are
/// restored.
const EXITS_AFTER_ROLLBACK: &str = r#"exec 7<>"$state/slow.alive"
finish_when_released() {
    log term
    : >"$state/term-seen"
    read -r _ <"$state/slow.release"
    log exit
    exit 0
}
trap finish_when_released TERM
ready
park
"#;
/// Stands in for `sleep` on the script's `PATH`. The script's stop windows count
/// `sleep` calls, so this makes the slow shutdown independent of wall-clock time:
/// the first `sleep` after the rollback releases the predecessor and returns only
/// once that process has exited (end of file on a FIFO it alone holds open).
const SLEEP_RELEASES_AFTER_ROLLBACK: &str = r#"#!/usr/bin/env bash
state="$F68_STATE"
if [[ -e "$state/term-seen" && ! -e "$state/released" ]] \
    && ! compgen -G "$F68_BIN_DIR/.riffdbd.prev.*" >/dev/null; then
    : >"$state/released"
    echo go >"$state/slow.release"
    read -r _ <"$state/slow.alive" || :
fi
exec "$F68_REAL_SLEEP" "$@"
"#;
/// The first instance turns into a process that is not riffdbd when asked,
/// modelling a recycled pid. Later instances serve normally.
const BECOMES_BYSTANDER: &str = r#"trap 'log term; exit 0' TERM
ready
if [[ ! -e "$state/morphed" ]]; then
    read -r _ <"$state/morph.req"
    : >"$state/morphed"
    exec -a bystander bash "$state/bystander.sh"
fi
park
"#;
const BYSTANDER: &str = r#"printf 'bystander start %s\n' "$$" >>"$F68_STATE/events"
trap 'printf "bystander term %s\n" "$$" >>"$F68_STATE/events"; exit 0' TERM
echo ack >"$F68_STATE/morph.ack"
while :; do read -r _ <&3 || :; done
"#;
/// Stands in for `install` on the script's `PATH`. The script runs it only after
/// its first identity check of the running pid and before the check that guards
/// SIGTERM, so the first call makes the predecessor change identity in between.
const INSTALL_TRIGGERS_BYSTANDER: &str = r#"#!/usr/bin/env bash
if [[ ! -e "$F68_STATE/morphed" ]]; then
    echo go >"$F68_STATE/morph.req"
    read -r _ <"$F68_STATE/morph.ack"
fi
exec "$F68_REAL_INSTALL" "$@"
"#;
/// Starts once, then refuses every later start.
const STARTS_ONCE: &str = "trap 'log term; exit 0' TERM\nif [[ -e \"$state/started\" ]]; then exit 1; fi\n: >\"$state/started\"\nready\npark\n";

/// Answers authenticated health; never reached by a failed upgrade.
const HEALTHY_CLI: &str = "#!/usr/bin/env bash\n# CANDIDATE_MARKER\nprintf '{\"ok\":true}\\n'\n";

fn daemon_double(marker: &str, role: &str, behaviour: &str) -> String {
    let mut script = DAEMON_DOUBLE_PREAMBLE
        .replace("@MARKER@", marker)
        .replace("@ROLE@", role);
    script.push_str(behaviour);
    script
}

fn failing_candidate() -> String {
    format!("#!/usr/bin/env bash\n# {CANDIDATE_MARKER}\nexit 1\n")
}

fn write_exec(path: &Path, body: &str) -> io::Result<()> {
    fs::write(path, body)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))
}

fn pid_is_live(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/status")).is_ok_and(|status| {
        !status
            .lines()
            .any(|line| line.starts_with("State:\tZ") || line.starts_with("State:\tX"))
    })
}

fn argv0_name(pid: u32) -> Option<String> {
    let raw = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let first = raw.split(|byte| *byte == 0).next()?;
    Path::new(std::str::from_utf8(first).ok()?)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str().ok_or_else(|| err("non-UTF8 path"))
}

fn err(msg: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    msg.into().into()
}

fn find_on_path(tool: &str) -> TestResult<PathBuf> {
    let search_path = std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?;
    std::env::split_paths(&search_path)
        .map(|dir| dir.join(tool))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| err(format!("{tool} not found on PATH")))
}

struct Fixture {
    _temp: tempfile::TempDir,
    cfg_dir: PathBuf,
    bin_dir: PathBuf,
    candidate_dir: PathBuf,
    state_dir: PathBuf,
    server_toml: PathBuf,
    lifeline: Option<fs::File>,
    predecessor: Option<Child>,
}

impl Fixture {
    fn new(predecessor_behaviour: &str, candidate_daemon: &str) -> TestResult<Self> {
        let temp = tempfile::Builder::new()
            .prefix("riffdb-f68-rollback-")
            .tempdir()?;
        let cfg_dir = temp.path().join("cfg");
        let bin_dir = cfg_dir.join("bin");
        let candidate_dir = temp.path().join("candidate");
        let state_dir = temp.path().join("state");
        for dir in [&bin_dir, &candidate_dir, &state_dir] {
            fs::create_dir_all(dir)?;
        }
        let server_toml = cfg_dir.join("server.toml");
        fs::write(&server_toml, "[server]\ndatabase = \"riffdb.redb\"\n")?;
        fs::write(cfg_dir.join("client.toml"), "# client\n")?;

        let inert = format!("#!/usr/bin/env bash\n# {PREDECESSOR_MARKER}\nexit 0\n");
        write_exec(
            &bin_dir.join("riffdbd"),
            &daemon_double(PREDECESSOR_MARKER, "predecessor", predecessor_behaviour),
        )?;
        write_exec(&bin_dir.join("riffdb"), &inert)?;
        write_exec(&bin_dir.join("riffdb-mcp"), &inert)?;
        write_exec(&candidate_dir.join("riffdbd"), candidate_daemon)?;
        write_exec(&candidate_dir.join("riffdb"), HEALTHY_CLI)?;
        write_exec(
            &candidate_dir.join("riffdb-mcp"),
            &format!("#!/usr/bin/env bash\n# {CANDIDATE_MARKER}\nexit 0\n"),
        )?;
        fs::write(state_dir.join("bystander.sh"), BYSTANDER)?;
        fs::write(state_dir.join("events"), b"")?;

        fs::create_dir_all(state_dir.join("tools"))?;
        for fifo in [
            "lifeline",
            "morph.req",
            "morph.ack",
            "slow.release",
            "slow.alive",
        ] {
            let made = Command::new("mkfifo").arg(state_dir.join(fifo)).status()?;
            if !made.success() {
                return Err(err(format!("mkfifo {fifo} failed")));
            }
        }
        // A read-write open of a FIFO never blocks; it lets the read-only handle
        // open too, and is then dropped so only daemon doubles remain as writers.
        let lifeline_path = state_dir.join("lifeline");
        let opener = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lifeline_path)?;
        let lifeline = fs::File::open(&lifeline_path)?;
        drop(opener);

        Ok(Self {
            _temp: temp,
            cfg_dir,
            bin_dir,
            candidate_dir,
            state_dir,
            server_toml,
            lifeline: Some(lifeline),
            predecessor: None,
        })
    }

    /// Starts the installed predecessor, records its pid file, and returns its
    /// pid once it has reported readiness.
    fn start_predecessor(&mut self) -> TestResult<u32> {
        let mut child = Command::new(self.bin_dir.join("riffdbd"))
            .args(["--config", path_str(&self.server_toml)?])
            .env("F68_STATE", &self.state_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let pid = child.id();
        let stdout = child.stdout.take();
        self.predecessor = Some(child);
        let mut ready = String::new();
        BufReader::new(stdout.ok_or_else(|| err("predecessor stdout missing"))?)
            .read_line(&mut ready)?;
        if !ready.starts_with(READY_PREFIX) {
            return Err(err(format!("predecessor double not ready: {ready:?}")));
        }
        if argv0_name(pid).as_deref() != Some("riffdbd") {
            return Err(err("predecessor double does not present as riffdbd"));
        }
        fs::write(self.cfg_dir.join("riffdbd.pid"), format!("{pid}\n"))?;
        Ok(pid)
    }

    fn tool(&self, name: &str, body: &str) -> io::Result<()> {
        write_exec(&self.state_dir.join("tools").join(name), body)
    }

    fn run_upgrade(&self, extra_env: &[(&str, &str)]) -> TestResult<Output> {
        let mut command = Command::new(workspace_root().join("scripts/release-source-upgrade"));
        let search_path = std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?;
        let mut tool_path = vec![self.state_dir.join("tools")];
        tool_path.extend(std::env::split_paths(&search_path));
        command
            .current_dir(workspace_root())
            .env("PATH", std::env::join_paths(tool_path)?)
            .env("F68_STATE", &self.state_dir)
            .env("F68_BIN_DIR", &self.bin_dir)
            .env("F68_REAL_SLEEP", find_on_path("sleep")?)
            .env("F68_REAL_INSTALL", find_on_path("install")?)
            .env("RIFFDB_UPGRADE_STOP_TIMEOUT_SECS", "1")
            .args([
                "upgrade",
                "--config-root",
                path_str(&self.cfg_dir)?,
                "--from-binaries",
                path_str(&self.candidate_dir)?,
            ])
            .stdin(Stdio::null());
        for (key, value) in extra_env {
            command.env(key, value);
        }
        Ok(command.output()?)
    }

    /// `(role, event, pid)` for everything the doubles recorded, in order.
    fn events(&self) -> TestResult<Vec<(String, String, u32)>> {
        let text = fs::read_to_string(self.state_dir.join("events"))?;
        text.lines()
            .map(|line| {
                let mut parts = line.split(' ');
                match (parts.next(), parts.next(), parts.next()) {
                    (Some(role), Some(event), Some(pid)) => {
                        Ok((role.to_owned(), event.to_owned(), pid.parse()?))
                    }
                    _ => Err(err(format!("malformed event line: {line:?}"))),
                }
            })
            .collect()
    }

    fn pids_with(&self, role: &str, event: &str) -> TestResult<Vec<u32>> {
        Ok(self
            .events()?
            .into_iter()
            .filter(|(r, e, _)| r == role && e == event)
            .map(|(_, _, pid)| pid)
            .collect())
    }

    /// Predecessor instances that are alive and still present as riffdbd.
    fn live_predecessors(&self) -> TestResult<Vec<u32>> {
        Ok(self
            .pids_with("predecessor", "start")?
            .into_iter()
            .filter(|pid| pid_is_live(*pid) && argv0_name(*pid).as_deref() == Some("riffdbd"))
            .collect())
    }

    fn pid_file(&self) -> PathBuf {
        self.cfg_dir.join("riffdbd.pid")
    }

    fn pid_file_pid(&self) -> TestResult<u32> {
        Ok(fs::read_to_string(self.pid_file())?.trim().parse()?)
    }

    fn installed_binaries_are_predecessor(&self) -> TestResult<bool> {
        for name in ["riffdbd", "riffdb", "riffdb-mcp"] {
            if !fs::read_to_string(self.bin_dir.join(name))?.contains(PREDECESSOR_MARKER) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn no_staged_binaries_remain(&self) -> TestResult<bool> {
        for entry in fs::read_dir(&self.bin_dir)? {
            if entry?.file_name().to_string_lossy().starts_with('.') {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Every failure: the previous binaries are back, nothing staged remains, and
    /// the pid file names exactly the running predecessor or is absent when none
    /// runs.
    fn assert_rolled_back_without_stale_pid(&self, case: &str, stderr: &str) -> TestResult<()> {
        assert!(
            self.installed_binaries_are_predecessor()?,
            "{case}: the previous binaries were not restored: {stderr}"
        );
        assert!(
            self.no_staged_binaries_remain()?,
            "{case}: staged binaries were left behind: {stderr}"
        );
        let running = self.live_predecessors()?;
        match running.as_slice() {
            [] => assert!(
                !self.pid_file().exists(),
                "{case}: no riffdbd runs but the pid file remains: {stderr}"
            ),
            [only] => assert_eq!(
                self.pid_file_pid()?,
                *only,
                "{case}: the pid file does not name the running predecessor: {stderr}"
            ),
            more => panic!("{case}: more than one predecessor runs: {more:?}: {stderr}"),
        }
        Ok(())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // SIGKILL every double that ever started, then block until each one has
        // released the lifeline, so no process outlives the test.
        if let Ok(events) = self.events() {
            for (_, event, pid) in events {
                if event == "start" && pid_is_live(pid) {
                    let _ = Command::new("kill")
                        .args(["-KILL", &pid.to_string()])
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
                }
            }
        }
        if let Some(mut child) = self.predecessor.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(mut lifeline) = self.lifeline.take() {
            let mut sink = Vec::new();
            let _ = lifeline.read_to_end(&mut sink);
        }
    }
}

fn stderr_text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

// req: AFC-014, REC-001
#[test]
fn f68_release_source_upgrade_rolls_back_on_candidate_failure_and_stop_timeout() -> TestResult<()> {
    let healthy_candidate = daemon_double(CANDIDATE_MARKER, "candidate", GRACEFUL);

    // Readiness failure, daemon previously stopped: roll back and leave no pid
    // file behind, since nothing runs.
    let stopped = Fixture::new(GRACEFUL, &failing_candidate())?;
    let out = stopped.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(
        !out.status.success(),
        "a failing candidate must fail: {stderr}"
    );
    assert!(
        stderr.contains("upgraded riffdbd failed readiness"),
        "{stderr}"
    );
    assert!(stopped.live_predecessors()?.is_empty(), "{stderr}");
    stopped.assert_rolled_back_without_stale_pid("readiness failure while stopped", &stderr)?;
    drop(stopped);

    // Readiness failure, daemon previously running: it is stopped with SIGTERM,
    // the candidate fails, and exactly one predecessor is restarted from the
    // restored binaries, named by the pid file.
    let mut running = Fixture::new(GRACEFUL, &failing_candidate())?;
    let original = running.start_predecessor()?;
    let out = running.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(
        !out.status.success(),
        "a failing candidate must fail: {stderr}"
    );
    assert_eq!(running.pids_with("predecessor", "term")?, vec![original]);
    let restarted = running.live_predecessors()?;
    assert_eq!(restarted.len(), 1, "{stderr}");
    assert_ne!(restarted[0], original);
    assert!(stderr.contains("restarted the predecessor"), "{stderr}");
    running.assert_rolled_back_without_stale_pid("readiness failure while running", &stderr)?;
    drop(running);

    // Readiness failure, and the restored predecessor then refuses to start:
    // nothing runs, so the pid file must not keep naming a dead process.
    let mut unrestartable = Fixture::new(STARTS_ONCE, &failing_candidate())?;
    let original = unrestartable.start_predecessor()?;
    let out = unrestartable.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(!out.status.success(), "{stderr}");
    assert_eq!(
        unrestartable.pids_with("predecessor", "term")?,
        vec![original]
    );
    assert!(unrestartable.live_predecessors()?.is_empty(), "{stderr}");
    assert!(stderr.contains("riffdbd is not running"), "{stderr}");
    unrestartable.assert_rolled_back_without_stale_pid("failed predecessor restart", &stderr)?;
    drop(unrestartable);

    // PID mismatch: the pid passes the first identity check and then stops being
    // riffdbd. It is never signalled, the binaries are restored, and the
    // vanished predecessor is restarted.
    let mut recycled_fixture = Fixture::new(BECOMES_BYSTANDER, &healthy_candidate)?;
    recycled_fixture.tool("install", INSTALL_TRIGGERS_BYSTANDER)?;
    let recycled = recycled_fixture.start_predecessor()?;
    let out = recycled_fixture.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(!out.status.success(), "a pid mismatch must fail: {stderr}");
    assert_eq!(
        recycled_fixture.pids_with("bystander", "start")?,
        vec![recycled],
        "the pid must have changed identity after the first check: {stderr}"
    );
    assert!(
        recycled_fixture.pids_with("bystander", "term")?.is_empty() && pid_is_live(recycled),
        "a pid that is no longer riffdbd must not be signalled: {stderr}"
    );
    assert!(
        stderr.contains("stopped being the predecessor riffdbd"),
        "{stderr}"
    );
    let running = recycled_fixture.live_predecessors()?;
    assert_eq!(running.len(), 1, "{stderr}");
    assert_ne!(running[0], recycled);
    assert!(
        recycled_fixture.pids_with("candidate", "start")?.is_empty(),
        "the candidate must not start after a failed stop"
    );
    recycled_fixture.assert_rolled_back_without_stale_pid("pid mismatch", &stderr)?;
    drop(recycled_fixture);

    // Stop timeout, predecessor never exits: roll back, leave the one original
    // predecessor running, never SIGKILL it, and start no second one.
    let mut stubborn = Fixture::new(IGNORES_TERM, &healthy_candidate)?;
    let original = stubborn.start_predecessor()?;
    let out = stubborn.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(!out.status.success(), "a stop timeout must fail: {stderr}");
    assert_eq!(
        stubborn.pids_with("predecessor", "term-ignored")?,
        vec![original],
        "the script must have reached SIGTERM of the verified predecessor: {stderr}"
    );
    assert_eq!(stubborn.live_predecessors()?, vec![original], "{stderr}");
    assert!(
        stubborn.pids_with("candidate", "start")?.is_empty(),
        "no candidate may start while the predecessor still runs"
    );
    assert!(stderr.contains("is still running"), "{stderr}");
    stubborn.assert_rolled_back_without_stale_pid("stop timeout, still running", &stderr)?;
    drop(stubborn);

    // Stop timeout, predecessor finishes shutting down just after the rollback:
    // the service must not be left down behind a stale pid file.
    let mut slow = Fixture::new(EXITS_AFTER_ROLLBACK, &healthy_candidate)?;
    slow.tool("sleep", SLEEP_RELEASES_AFTER_ROLLBACK)?;
    let original = slow.start_predecessor()?;
    let out = slow.run_upgrade(&[])?;
    let stderr = stderr_text(&out);
    assert!(
        slow.state_dir.join("released").is_file(),
        "the predecessor must have been released only after the rollback: {stderr}"
    );
    assert!(!out.status.success(), "a stop timeout must fail: {stderr}");
    assert_eq!(
        slow.pids_with("predecessor", "exit")?,
        vec![original],
        "the original predecessor must exit on its own, never by SIGKILL: {stderr}"
    );
    let running = slow.live_predecessors()?;
    assert_eq!(running.len(), 1, "{stderr}");
    assert_ne!(running[0], original);
    assert!(
        slow.pids_with("candidate", "start")?.is_empty(),
        "the candidate must not start after a failed stop"
    );
    assert!(stderr.contains("restarted the predecessor"), "{stderr}");
    slow.assert_rolled_back_without_stale_pid("stop timeout, late exit", &stderr)?;
    Ok(())
}
