//! Bounded child-process lifecycle used by recovery tests.

use std::collections::VecDeque;
use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::io::{BufRead, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Maximum process arguments accepted by the test controller.
pub const MAX_CHILD_ARGUMENTS: usize = 64;
/// Maximum environment entries accepted by the test controller.
pub const MAX_CHILD_ENVIRONMENT_ENTRIES: usize = 32;
/// Maximum bytes in one argument, environment component, or readiness line.
pub const MAX_CHILD_COMPONENT_BYTES: usize = 4_096;
/// Readiness lines handed to the parent's channel ahead of its reads.
pub const MAX_BUFFERED_READINESS_LINES: usize = 256;
/// Unread lines retained in memory; later unread lines spill to a private,
/// already unlinked file, so no line is lost while the parent is busy.
pub const MAX_RETAINED_READINESS_LINES: usize = 4_096;
/// Maximum bytes spilled for one child. Beyond it the reader reports an
/// explicit error line in order, never a silent loss.
pub const MAX_SPILLED_READINESS_BYTES: u64 = 256 * 1024 * 1024;
/// Maximum shutdown-evidence lines in one checked lifecycle transition.
pub const MAX_LIFECYCLE_EVIDENCE_LINES: usize = 16;
/// Maximum bytes of one stderr log file. Past it the file is renamed to
/// its `.1` sibling, replacing the previous one, and a new file starts, so a
/// daemon's kept stderr never exceeds twice this bound.
pub const MAX_STDERR_LOG_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum bytes [`stderr_log_tail`] reads from the end of a stderr log.
pub const MAX_STDERR_TAIL_BYTES: u64 = 64 * 1024;

const REAPER_POLL: Duration = Duration::from_millis(10);
const DROP_KILL_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounded immutable process launch specification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildProcessSpec {
    executable: PathBuf,
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    inherit_environment: bool,
    stderr_log: Option<PathBuf>,
}

impl ChildProcessSpec {
    /// Starts one checked process specification.
    pub fn new(executable: impl Into<PathBuf>) -> Result<Self, ChildProcessSpecError> {
        let executable = executable.into();
        validate_component(executable.as_os_str())?;
        Ok(Self {
            executable,
            arguments: Vec::new(),
            environment: Vec::new(),
            inherit_environment: true,
            stderr_log: None,
        })
    }

    /// Clears the parent environment before adding the explicitly selected entries.
    #[must_use]
    pub fn clear_environment(mut self) -> Self {
        self.inherit_environment = false;
        self
    }

    /// Appends one bounded argument.
    pub fn arg(mut self, argument: impl Into<OsString>) -> Result<Self, ChildProcessSpecError> {
        if self.arguments.len() == MAX_CHILD_ARGUMENTS {
            return Err(ChildProcessSpecError::TooManyArguments);
        }
        let argument = argument.into();
        validate_component(&argument)?;
        self.arguments.push(argument);
        Ok(self)
    }

    /// Appends one bounded environment entry with a unique key.
    pub fn env(
        mut self,
        key: impl Into<OsString>,
        value: impl Into<OsString>,
    ) -> Result<Self, ChildProcessSpecError> {
        if self.environment.len() == MAX_CHILD_ENVIRONMENT_ENTRIES {
            return Err(ChildProcessSpecError::TooManyEnvironmentEntries);
        }
        let key = key.into();
        let value = value.into();
        validate_component(&key)?;
        validate_component(&value)?;
        if key.as_encoded_bytes().contains(&b'=')
            || self
                .environment
                .iter()
                .any(|(existing, _)| existing == &key)
        {
            return Err(ChildProcessSpecError::InvalidEnvironment);
        }
        self.environment.push((key, value));
        Ok(self)
    }

    /// Keeps the child's stderr in `path`, with each stdout line too
    /// (prefixed `[stdout] `), appended across restarts of the same name and
    /// bounded by [`MAX_STDERR_LOG_BYTES`] with one rotated `.1` sibling,
    /// instead of discarding it. [`stderr_log_tail`] reads it
    /// back, for example when a test fails.
    #[must_use]
    pub fn stderr_log(mut self, path: impl Into<PathBuf>) -> Self {
        self.stderr_log = Some(path.into());
        self
    }

    /// Returns the stderr log this specification keeps, if any.
    #[must_use]
    pub fn stderr_log_path(&self) -> Option<&Path> {
        self.stderr_log.as_deref()
    }

    /// Returns the executable selected by the test.
    #[must_use]
    pub fn executable(&self) -> &Path {
        &self.executable
    }

    /// Borrows the exact bounded argument vector.
    #[must_use]
    pub fn arguments(&self) -> &[OsString] {
        &self.arguments
    }

    /// Borrows the exact bounded environment vector.
    #[must_use]
    pub fn environment(&self) -> &[(OsString, OsString)] {
        &self.environment
    }

    /// Reports whether unlisted parent environment entries are inherited.
    #[must_use]
    pub const fn inherits_environment(&self) -> bool {
        self.inherit_environment
    }
}

fn validate_component(value: &OsStr) -> Result<(), ChildProcessSpecError> {
    if value.is_empty() || value.as_encoded_bytes().len() > MAX_CHILD_COMPONENT_BYTES {
        Err(ChildProcessSpecError::InvalidComponent)
    } else {
        Ok(())
    }
}

/// Closed launch-specification validation error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChildProcessSpecError {
    /// One path, argument, key, or value was empty or oversized.
    InvalidComponent,
    /// The argument count exceeded its fixed test bound.
    TooManyArguments,
    /// The environment count exceeded its fixed test bound.
    TooManyEnvironmentEntries,
    /// An environment key was duplicated or contained `=`.
    InvalidEnvironment,
}

impl fmt::Display for ChildProcessSpecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidComponent => "child process component is invalid",
            Self::TooManyArguments => "child process argument bound exceeded",
            Self::TooManyEnvironmentEntries => "child process environment bound exceeded",
            Self::InvalidEnvironment => "child process environment is invalid",
        })
    }
}

impl Error for ChildProcessSpecError {}

/// Drained output counts recorded when a child exits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChildOutputCounts {
    /// Total stdout bytes consumed by the bounded readiness reader.
    pub stdout_bytes: usize,
    /// Total stderr bytes drained without interpretation.
    pub stderr_bytes: usize,
}

/// One exited child and its drained-output evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChildExit {
    /// Operating-system exit status.
    pub status: ExitStatus,
    /// Bounded readers' total consumed byte counts.
    pub output: ChildOutputCounts,
}

/// One checked shutdown-evidence block followed by rebound readiness.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildLifecycleTransition {
    /// The exact bounded readiness line following the evidence block.
    pub readiness: String,
    /// Number of evidence lines consumed in the caller-declared order.
    pub evidence_lines: usize,
}

enum ReaperCommand {
    Kill,
}

/// Owning controller for one recovery child.
///
/// The controller never interprets stderr and never exposes a raw `Child`.
/// Drop performs a bounded best-effort kill so failed tests do not retain
/// database locks.
pub struct ChildProcessController {
    pid: u32,
    stdin: Option<ChildStdin>,
    readiness: Option<Receiver<io::Result<String>>>,
    reaper_commands: SyncSender<ReaperCommand>,
    exited: Receiver<io::Result<ExitStatus>>,
    reaper: Option<JoinHandle<()>>,
    stdout: Option<JoinHandle<usize>>,
    stderr: Option<JoinHandle<usize>>,
    exit_observed: bool,
}

impl ChildProcessController {
    /// Spawns one checked process with piped lifecycle channels.
    pub fn spawn(specification: &ChildProcessSpec) -> Result<Self, ChildProcessError> {
        let mut command = Command::new(specification.executable());
        if !specification.inherits_environment() {
            command.env_clear();
        }
        command
            .args(specification.arguments())
            .envs(
                specification
                    .environment()
                    .iter()
                    .map(|(key, value)| (key, value)),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().map_err(ChildProcessError::Io)?;
        let pid = child.id();
        let stdin = child.stdin.take().ok_or(ChildProcessError::MissingPipe)?;
        let stdout = child.stdout.take().ok_or(ChildProcessError::MissingPipe)?;
        let stderr = child.stderr.take().ok_or(ChildProcessError::MissingPipe)?;

        let (readiness_sender, readiness) = mpsc::sync_channel(MAX_BUFFERED_READINESS_LINES);
        let spool = Arc::new(LineSpool::new());
        let feeder = Arc::clone(&spool);
        thread::spawn(move || feed_readiness(&feeder, &readiness_sender));
        let log: SharedLog = Arc::new(Mutex::new(
            specification
                .stderr_log
                .as_deref()
                .and_then(BoundedLog::open),
        ));
        let stdout_log = Arc::clone(&log);
        let stdout = thread::spawn(move || read_bounded_lines(stdout, &spool, &stdout_log));
        let stderr = thread::spawn(move || log_stream(stderr, &log));
        let (reaper_commands, commands) = mpsc::sync_channel(1);
        let (exit_sender, exited) = mpsc::sync_channel(1);
        let reaper = thread::spawn(move || reap_child(child, commands, exit_sender));

        Ok(Self {
            pid,
            stdin: Some(stdin),
            readiness: Some(readiness),
            reaper_commands,
            exited,
            reaper: Some(reaper),
            stdout: Some(stdout),
            stderr: Some(stderr),
            exit_observed: false,
        })
    }

    /// Returns the operating-system process identifier of the child.
    #[must_use]
    pub const fn pid(&self) -> u32 {
        self.pid
    }

    /// Pauses the running child (`SIGSTOP`) without terminating it.
    #[cfg(unix)]
    pub fn pause(&self) -> Result<(), ChildProcessError> {
        self.signal_unix("-STOP")
    }

    /// Resumes a paused child (`SIGCONT`).
    #[cfg(unix)]
    pub fn resume(&self) -> Result<(), ChildProcessError> {
        self.signal_unix("-CONT")
    }

    #[cfg(unix)]
    fn signal_unix(&self, signal: &str) -> Result<(), ChildProcessError> {
        if self.exit_observed {
            return Err(ChildProcessError::ExitAlreadyObserved);
        }
        let status = Command::new("kill")
            .args([signal, &self.pid.to_string()])
            .status()
            .map_err(ChildProcessError::Io)?;
        if status.success() {
            Ok(())
        } else {
            Err(ChildProcessError::Io(io::Error::other(format!(
                "kill {signal} {} exited with {status}",
                self.pid
            ))))
        }
    }

    /// Waits for the next complete line and requires the supplied prefix.
    pub fn wait_for_readiness(
        &self,
        prefix: &str,
        deadline: Duration,
    ) -> Result<String, ChildProcessError> {
        if prefix.is_empty() || prefix.len() > MAX_CHILD_COMPONENT_BYTES {
            return Err(ChildProcessError::InvalidReadinessPrefix);
        }
        let Some(readiness) = self.readiness.as_ref() else {
            return Err(ChildProcessError::ReadinessDisconnected);
        };
        match readiness.recv_timeout(deadline) {
            Ok(Ok(line)) if line.starts_with(prefix) => Ok(line),
            Ok(Ok(_)) => Err(ChildProcessError::UnexpectedReadiness),
            Ok(Err(error)) => Err(ChildProcessError::Io(error)),
            Err(RecvTimeoutError::Timeout) => Err(ChildProcessError::ReadinessTimeout),
            Err(RecvTimeoutError::Disconnected) => Err(ChildProcessError::ReadinessDisconnected),
        }
    }

    /// Requires one ordered shutdown-evidence block followed by readiness.
    ///
    /// The supplied deadline covers the complete transition, not each line.
    /// No output is skipped: an omitted, reordered, additional, or malformed
    /// line fails the transition before the rebound readiness is accepted.
    pub fn wait_for_evidence_then_readiness(
        &self,
        evidence_prefixes: &[&str],
        readiness_prefix: &str,
        deadline: Duration,
    ) -> Result<ChildLifecycleTransition, ChildProcessError> {
        validate_lifecycle_protocol(evidence_prefixes, readiness_prefix)?;
        let Some(readiness) = self.readiness.as_ref() else {
            return Err(ChildProcessError::ReadinessDisconnected);
        };
        wait_for_lifecycle_transition(readiness, evidence_prefixes, readiness_prefix, deadline)
    }

    /// Sends one exact shutdown command and requires a successful bounded exit.
    pub fn shutdown_cleanly(
        &mut self,
        shutdown_command: &[u8],
        deadline: Duration,
    ) -> Result<ChildExit, ChildProcessError> {
        if shutdown_command.is_empty() || shutdown_command.len() > MAX_CHILD_COMPONENT_BYTES {
            return Err(ChildProcessError::InvalidShutdownCommand);
        }
        let mut stdin = self.stdin.take().ok_or(ChildProcessError::StdinClosed)?;
        stdin
            .write_all(shutdown_command)
            .map_err(ChildProcessError::Io)?;
        stdin.flush().map_err(ChildProcessError::Io)?;
        drop(stdin);
        let exit = self.wait_for_exit(deadline)?;
        if !exit.status.success() {
            return Err(ChildProcessError::UnsuccessfulExit(exit));
        }
        Ok(exit)
    }

    /// Abruptly terminates the child and returns its observed exit.
    pub fn kill(&mut self, deadline: Duration) -> Result<ChildExit, ChildProcessError> {
        self.stdin.take();
        self.reaper_commands
            .send(ReaperCommand::Kill)
            .map_err(|_| ChildProcessError::ReaperDisconnected)?;
        self.wait_for_exit(deadline)
    }

    /// Waits for a natural exit without sending lifecycle input.
    pub fn wait_for_exit(&mut self, deadline: Duration) -> Result<ChildExit, ChildProcessError> {
        if self.exit_observed {
            return Err(ChildProcessError::ExitAlreadyObserved);
        }
        let status = match self.exited.recv_timeout(deadline) {
            Ok(result) => result.map_err(ChildProcessError::Io)?,
            Err(RecvTimeoutError::Timeout) => return Err(ChildProcessError::ExitTimeout),
            Err(RecvTimeoutError::Disconnected) => {
                return Err(ChildProcessError::ReaperDisconnected);
            }
        };
        self.exit_observed = true;
        let output = self.join_threads()?;
        Ok(ChildExit { status, output })
    }

    fn join_threads(&mut self) -> Result<ChildOutputCounts, ChildProcessError> {
        if let Some(reaper) = self.reaper.take() {
            reaper
                .join()
                .map_err(|_| ChildProcessError::ControllerPanicked)?;
        }
        let stdout_bytes = self
            .stdout
            .take()
            .ok_or(ChildProcessError::ControllerAlreadyJoined)?
            .join()
            .map_err(|_| ChildProcessError::ControllerPanicked)?;
        let stderr_bytes = self
            .stderr
            .take()
            .ok_or(ChildProcessError::ControllerAlreadyJoined)?
            .join()
            .map_err(|_| ChildProcessError::ControllerPanicked)?;
        Ok(ChildOutputCounts {
            stdout_bytes,
            stderr_bytes,
        })
    }
}

impl fmt::Debug for ChildProcessController {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChildProcessController")
            .field("stdin_open", &self.stdin.is_some())
            .field("exit_observed", &self.exit_observed)
            .finish_non_exhaustive()
    }
}

impl Drop for ChildProcessController {
    fn drop(&mut self) {
        self.stdin.take();
        self.readiness.take();
        if !self.exit_observed {
            let _ = self.reaper_commands.send(ReaperCommand::Kill);
            if self.exited.recv_timeout(DROP_KILL_TIMEOUT).is_ok() {
                self.exit_observed = true;
                let _ = self.join_threads();
            }
        }
    }
}

fn reap_child(
    mut child: Child,
    commands: Receiver<ReaperCommand>,
    exited: SyncSender<io::Result<ExitStatus>>,
) {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let _ = exited.send(Ok(status));
                return;
            }
            Ok(None) => {}
            Err(error) => {
                let _ = exited.send(Err(error));
                return;
            }
        }
        match commands.recv_timeout(REAPER_POLL) {
            Ok(ReaperCommand::Kill) | Err(RecvTimeoutError::Disconnected) => {
                let _ = child.kill();
                let _ = exited.send(child.wait());
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

/// Reads the child's stdout as fast as it is written, so the child never
/// blocks on its pipe, and keeps every line for the parent in order.
fn read_bounded_lines(stdout: ChildStdout, spool: &LineSpool, log: &SharedLog) -> usize {
    let mut reader = BufReader::new(stdout);
    let mut total = 0usize;
    loop {
        match read_bounded_line(&mut reader, MAX_CHILD_COMPONENT_BYTES) {
            Ok(Some((line, bytes))) => {
                total = total.saturating_add(bytes);
                write_log(log, format!("[stdout] {line}\n").as_bytes());
                if !spool.push(Ok(line)) {
                    spool.close();
                    return total.saturating_add(drain_reader(&mut reader));
                }
            }
            Ok(None) => {
                spool.close();
                return total;
            }
            Err(error) => {
                spool.push(Err(error));
                spool.close();
                return total.saturating_add(drain_reader(&mut reader));
            }
        }
    }
}

/// Moves spooled lines into the parent's bounded channel, blocking on it
/// rather than dropping a line; it ends at the spool's end or when the
/// parent stops reading.
fn feed_readiness(spool: &LineSpool, sender: &SyncSender<io::Result<String>>) {
    while let Some(item) = spool.pop() {
        if sender.send(item).is_err() {
            spool.abandon();
            return;
        }
    }
}

/// An ordered, lossless queue of a child's stdout lines: a bounded window in
/// memory, then a spill file once the window is full. Once a line has
/// spilled, every later line spills too until the file is read back, so the
/// order is kept. The spill is bounded; past the bound the reader queues one
/// error and stops, which the parent sees in order.
struct LineSpool {
    state: Mutex<SpoolState>,
    ready: Condvar,
}

#[derive(Default)]
struct SpoolState {
    memory: VecDeque<io::Result<String>>,
    spill: Option<Spill>,
    spilled_lines: usize,
    spilled_bytes: u64,
    closed: bool,
    abandoned: bool,
}

struct Spill {
    writer: File,
    reader: BufReader<File>,
}

static SPILL_COUNTER: AtomicU64 = AtomicU64::new(0);

impl Spill {
    /// A private file in the temporary directory, unlinked at once: the
    /// two open handles are its only names.
    fn create() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!(
            "riffdb-child-stdout-{}-{}",
            std::process::id(),
            SPILL_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let reader = File::open(&path);
        std::fs::remove_file(&path)?;
        Ok(Self {
            writer,
            reader: BufReader::new(reader?),
        })
    }
}

impl LineSpool {
    fn new() -> Self {
        Self {
            state: Mutex::new(SpoolState::default()),
            ready: Condvar::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SpoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues one line. False once the parent stopped reading or the spill
    /// failed or exceeded its bound (after queueing that error).
    fn push(&self, item: io::Result<String>) -> bool {
        let mut state = self.lock();
        if state.abandoned {
            return false;
        }
        let kept = match item {
            Ok(line)
                if state.spilled_lines == 0
                    && state.memory.len() < MAX_RETAINED_READINESS_LINES =>
            {
                state.memory.push_back(Ok(line));
                true
            }
            Ok(line) => match spill(&mut state, &line) {
                Ok(()) => true,
                Err(error) => {
                    state.memory.push_back(Err(error));
                    false
                }
            },
            Err(error) => {
                // An error ends the stream: it is queued after every line.
                state.memory.push_back(Err(error));
                true
            }
        };
        drop(state);
        self.ready.notify_all();
        kept
    }

    fn close(&self) {
        self.lock().closed = true;
        self.ready.notify_all();
    }

    fn abandon(&self) {
        self.lock().abandoned = true;
        self.ready.notify_all();
    }

    /// The oldest unread item, waiting for one; `None` at the end.
    fn pop(&self) -> Option<io::Result<String>> {
        let mut state = self.lock();
        loop {
            // A queued error is the stream's last item: lines spilled
            // before it are delivered first.
            if let Some(Ok(_)) = state.memory.front() {
                return state.memory.pop_front();
            }
            if state.spilled_lines > 0 {
                return Some(unspill(&mut state));
            }
            if let Some(item) = state.memory.pop_front() {
                return Some(item);
            }
            if state.closed || state.abandoned {
                return None;
            }
            state = self
                .ready
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

fn spill(state: &mut SpoolState, line: &str) -> io::Result<()> {
    let bytes = u64::try_from(line.len())
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    if state.spilled_bytes.saturating_add(bytes) > MAX_SPILLED_READINESS_BYTES {
        return Err(io::Error::other("child stdout spill exceeded its bound"));
    }
    if state.spill.is_none() {
        state.spill = Some(Spill::create()?);
    }
    let spill = state
        .spill
        .as_mut()
        .ok_or_else(|| io::Error::other("no spill"))?;
    spill.writer.write_all(line.as_bytes())?;
    spill.writer.write_all(b"\n")?;
    state.spilled_lines += 1;
    state.spilled_bytes = state.spilled_bytes.saturating_add(bytes);
    Ok(())
}

fn unspill(state: &mut SpoolState) -> io::Result<String> {
    let spill = state
        .spill
        .as_mut()
        .ok_or_else(|| io::Error::other("no spill"))?;
    let mut line = String::new();
    spill.reader.read_line(&mut line)?;
    if line.pop() != Some('\n') {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "child stdout spill ended inside a line",
        ));
    }
    state.spilled_lines -= 1;
    if state.spilled_lines == 0 {
        // Read back in full: start the next spill from an empty file.
        spill.writer.set_len(0)?;
        spill.writer.seek(SeekFrom::Start(0))?;
        spill.reader.seek(SeekFrom::Start(0))?;
        state.spilled_bytes = 0;
    }
    Ok(line)
}

fn read_bounded_line(
    reader: &mut impl Read,
    maximum: usize,
) -> io::Result<Option<(String, usize)>> {
    let mut bytes = Vec::with_capacity(maximum.min(128));
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte)? {
            0 if bytes.is_empty() => return Ok(None),
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "child readiness line ended without newline",
                ));
            }
            1 => {
                if byte[0] == b'\n' {
                    let consumed = bytes.len().saturating_add(1);
                    let line = String::from_utf8(bytes).map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "child readiness line was not UTF-8",
                        )
                    })?;
                    return Ok(Some((line, consumed)));
                }
                if bytes.len() == maximum {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "child readiness line exceeded its bound",
                    ));
                }
                bytes.push(byte[0]);
            }
            _ => unreachable!("one-byte read returned more than one byte"),
        }
    }
}

/// The kept log one child's stderr and stdout lines share, if any.
type SharedLog = Arc<Mutex<Option<BoundedLog>>>;

/// Appends `bytes` to the kept log. A log that cannot be written is dropped:
/// output never blocks the child.
fn write_log(log: &SharedLog, bytes: &[u8]) {
    let mut log = log.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(active) = log.as_mut()
        && active.write(bytes).is_err()
    {
        *log = None;
    }
}

/// Copies the child's stderr into the kept log, or drains it without one.
fn log_stream(stderr: ChildStderr, log: &SharedLog) -> usize {
    let mut reader = BufReader::new(stderr);
    let mut total = 0usize;
    let mut buffer = [0_u8; 4_096];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) | Err(_) => return total,
            Ok(read) => {
                total = total.saturating_add(read);
                write_log(log, &buffer[..read]);
            }
        }
    }
}

struct BoundedLog {
    path: PathBuf,
    file: File,
    bytes: u64,
}

impl BoundedLog {
    fn open(path: &Path) -> Option<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .ok()?;
        let bytes = file.metadata().ok()?.len();
        Some(Self {
            path: path.to_path_buf(),
            file,
            bytes,
        })
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if self.bytes.saturating_add(length) > MAX_STDERR_LOG_BYTES && self.bytes > 0 {
            std::fs::rename(&self.path, rotated(&self.path))?;
            self.file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?;
            self.bytes = 0;
        }
        self.file.write_all(bytes)?;
        self.bytes = self.bytes.saturating_add(length);
        Ok(())
    }
}

fn rotated(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".1");
    PathBuf::from(name)
}

/// The last `lines` lines of the stderr log at `path`, reading at most
/// [`MAX_STDERR_TAIL_BYTES`] from the end of it and of its rotated sibling;
/// empty when neither exists.
#[must_use]
pub fn stderr_log_tail(path: &Path, lines: usize) -> String {
    let mut bytes = tail_bytes(&rotated(path));
    bytes.extend(tail_bytes(path));
    let text = String::from_utf8_lossy(&bytes);
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

fn tail_bytes(path: &Path) -> Vec<u8> {
    let Ok(mut file) = File::open(path) else {
        return Vec::new();
    };
    let length = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let start = length.saturating_sub(MAX_STDERR_TAIL_BYTES);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return Vec::new();
    }
    let mut bytes = Vec::new();
    let _ = file.take(MAX_STDERR_TAIL_BYTES).read_to_end(&mut bytes);
    bytes
}

fn drain_reader(reader: &mut impl Read) -> usize {
    let mut total = 0usize;
    let mut buffer = [0_u8; 4_096];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) | Err(_) => return total,
            Ok(read) => total = total.saturating_add(read),
        }
    }
}

/// Closed process-controller failure.
#[derive(Debug)]
pub enum ChildProcessError {
    /// Operating-system process or pipe failure.
    Io(io::Error),
    /// A configured process pipe was unexpectedly absent.
    MissingPipe,
    /// The readiness prefix was empty or oversized.
    InvalidReadinessPrefix,
    /// A complete readiness line did not carry the expected prefix.
    UnexpectedReadiness,
    /// The declared lifecycle-evidence protocol was empty or exceeded a bound.
    InvalidLifecycleEvidenceProtocol,
    /// A lifecycle-evidence line was omitted, reordered, or had the wrong kind.
    UnexpectedLifecycleEvidence,
    /// The named one-based lifecycle-evidence ordinal did not arrive in time.
    LifecycleEvidenceTimeout(u8),
    /// Rebound readiness did not arrive after the complete evidence block.
    LifecycleReboundReadinessTimeout,
    /// No readiness line arrived before the explicit deadline.
    ReadinessTimeout,
    /// The readiness reader ended before yielding another line.
    ReadinessDisconnected,
    /// The shutdown command was empty or oversized.
    InvalidShutdownCommand,
    /// The process stdin had already been consumed.
    StdinClosed,
    /// The process did not exit before the explicit deadline.
    ExitTimeout,
    /// The process reaper ended unexpectedly.
    ReaperDisconnected,
    /// Exit was already consumed.
    ExitAlreadyObserved,
    /// A controller thread was joined twice.
    ControllerAlreadyJoined,
    /// A controller thread panicked.
    ControllerPanicked,
    /// A clean shutdown produced a failure status.
    UnsuccessfulExit(ChildExit),
}

impl fmt::Display for ChildProcessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Io(_) => "child process I/O failed",
            Self::MissingPipe => "child process pipe was missing",
            Self::InvalidReadinessPrefix => "child readiness prefix is invalid",
            Self::UnexpectedReadiness => "child emitted an unexpected readiness line",
            Self::InvalidLifecycleEvidenceProtocol => {
                "child lifecycle evidence protocol is invalid"
            }
            Self::UnexpectedLifecycleEvidence => "child emitted unexpected lifecycle evidence",
            Self::LifecycleEvidenceTimeout(ordinal) => {
                return write!(
                    formatter,
                    "child lifecycle evidence line {ordinal} timed out"
                );
            }
            Self::LifecycleReboundReadinessTimeout => {
                "child rebound readiness timed out after lifecycle evidence"
            }
            Self::ReadinessTimeout => "child readiness timed out",
            Self::ReadinessDisconnected => "child readiness reader disconnected",
            Self::InvalidShutdownCommand => "child shutdown command is invalid",
            Self::StdinClosed => "child stdin is closed",
            Self::ExitTimeout => "child exit timed out",
            Self::ReaperDisconnected => "child process reaper disconnected",
            Self::ExitAlreadyObserved => "child exit was already observed",
            Self::ControllerAlreadyJoined => "child controller was already joined",
            Self::ControllerPanicked => "child controller thread panicked",
            Self::UnsuccessfulExit(_) => "child clean shutdown returned failure",
        })
    }
}

fn validate_lifecycle_protocol(
    evidence_prefixes: &[&str],
    readiness_prefix: &str,
) -> Result<(), ChildProcessError> {
    if evidence_prefixes.is_empty()
        || evidence_prefixes.len() > MAX_LIFECYCLE_EVIDENCE_LINES
        || readiness_prefix.is_empty()
        || readiness_prefix.len() > MAX_CHILD_COMPONENT_BYTES
        || evidence_prefixes.iter().any(|prefix| {
            prefix.is_empty()
                || prefix.len() > MAX_CHILD_COMPONENT_BYTES
                || *prefix == readiness_prefix
        })
    {
        return Err(ChildProcessError::InvalidLifecycleEvidenceProtocol);
    }
    Ok(())
}

fn wait_for_lifecycle_transition(
    receiver: &Receiver<io::Result<String>>,
    evidence_prefixes: &[&str],
    readiness_prefix: &str,
    deadline: Duration,
) -> Result<ChildLifecycleTransition, ChildProcessError> {
    let started = Instant::now();
    for (index, prefix) in evidence_prefixes.iter().enumerate() {
        let ordinal = u8::try_from(index.saturating_add(1))
            .map_err(|_| ChildProcessError::InvalidLifecycleEvidenceProtocol)?;
        let remaining = remaining_transition_time(started, deadline)
            .map_err(|_| ChildProcessError::LifecycleEvidenceTimeout(ordinal))?;
        match receiver.recv_timeout(remaining) {
            Ok(Ok(line)) if line.starts_with(prefix) => {}
            Ok(Ok(_)) => return Err(ChildProcessError::UnexpectedLifecycleEvidence),
            Ok(Err(error)) => return Err(ChildProcessError::Io(error)),
            Err(RecvTimeoutError::Timeout) => {
                return Err(ChildProcessError::LifecycleEvidenceTimeout(ordinal));
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(ChildProcessError::ReadinessDisconnected);
            }
        }
    }
    let remaining = remaining_transition_time(started, deadline)
        .map_err(|_| ChildProcessError::LifecycleReboundReadinessTimeout)?;
    let readiness = match receiver.recv_timeout(remaining) {
        Ok(Ok(line)) if line.starts_with(readiness_prefix) => line,
        Ok(Ok(_)) => return Err(ChildProcessError::UnexpectedReadiness),
        Ok(Err(error)) => return Err(ChildProcessError::Io(error)),
        Err(RecvTimeoutError::Timeout) => {
            return Err(ChildProcessError::LifecycleReboundReadinessTimeout);
        }
        Err(RecvTimeoutError::Disconnected) => {
            return Err(ChildProcessError::ReadinessDisconnected);
        }
    };
    Ok(ChildLifecycleTransition {
        readiness,
        evidence_lines: evidence_prefixes.len(),
    })
}

fn remaining_transition_time(
    started: Instant,
    deadline: Duration,
) -> Result<Duration, ChildProcessError> {
    deadline
        .checked_sub(started.elapsed())
        .filter(|remaining| !remaining.is_zero())
        .ok_or(ChildProcessError::ReadinessTimeout)
}

impl Error for ChildProcessError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_spec_is_bounded_and_environment_keys_are_unique() {
        let spec = ChildProcessSpec::new("/test/riffdbd")
            .expect("executable")
            .clear_environment()
            .arg("--database")
            .expect("argument")
            .arg("/tmp/riffdb.redb")
            .expect("argument")
            .env("RIFFDB_MODE", "recovery")
            .expect("environment");
        assert_eq!(spec.arguments().len(), 2);
        assert_eq!(spec.environment().len(), 1);
        assert!(!spec.inherits_environment());
        assert_eq!(
            spec.clone().env("RIFFDB_MODE", "other"),
            Err(ChildProcessSpecError::InvalidEnvironment)
        );
    }

    /// A test that reads a daemon's lines late never loses one: every line
    /// written while nobody read, far past the channel and the retained
    /// window, arrives in order, and the child is never blocked on its pipe.
    #[test]
    fn unread_lines_are_kept_in_order_past_every_buffer() {
        const LINES: usize = 20_000;
        let spec = ChildProcessSpec::new("/bin/sh")
            .expect("executable")
            .arg("-c")
            .expect("argument")
            .arg(format!(
                "i=0; while [ $i -lt {LINES} ]; do echo \"line\t$i\"; i=$((i+1)); done; echo end"
            ))
            .expect("argument");
        let mut process = ChildProcessController::spawn(&spec).expect("spawn");
        // The child writes every line and exits before one is read.
        let exit = process
            .wait_for_exit(Duration::from_secs(60))
            .expect("the child is never blocked on an unread pipe");
        assert!(exit.status.success());
        for index in 0..LINES {
            let line = process
                .wait_for_readiness("line\t", Duration::from_secs(10))
                .unwrap_or_else(|error| panic!("line {index} was lost: {error:?}"));
            assert_eq!(line, format!("line\t{index}"));
        }
        assert_eq!(
            process
                .wait_for_readiness("end", Duration::from_secs(10))
                .expect("the last line"),
            "end"
        );
        assert!(matches!(
            process.wait_for_readiness("end", Duration::from_secs(10)),
            Err(ChildProcessError::ReadinessDisconnected)
        ));
    }

    /// A kept stderr log is appended across restarts, never exceeds its
    /// bound plus one rotated sibling, and its tail is the last lines written.
    #[test]
    fn stderr_log_is_bounded_and_its_tail_is_the_last_lines() {
        let directory =
            std::env::temp_dir().join(format!("riffdb-stderr-log-test-{}", std::process::id()));
        std::fs::create_dir_all(&directory).expect("directory");
        let log = directory.join("node.stderr.log");
        for run in 0..2 {
            let spec = ChildProcessSpec::new("/bin/sh")
                .expect("executable")
                .stderr_log(&log)
                .arg("-c")
                .expect("argument")
                .arg(format!(
                    "echo stdout-{run}; yes filler-line | head -c 3000000 >&2; echo last-{run} >&2"
                ))
                .expect("argument");
            let mut process = ChildProcessController::spawn(&spec).expect("spawn");
            let exit = process
                .wait_for_exit(Duration::from_secs(60))
                .expect("exit");
            assert!(exit.status.success());
            assert_eq!(exit.output.stderr_bytes, 3_000_000 + 7);
        }
        let current = std::fs::metadata(&log).expect("log").len();
        let previous = std::fs::metadata(rotated(&log)).expect("rotated").len();
        assert!(current <= MAX_STDERR_LOG_BYTES && previous <= MAX_STDERR_LOG_BYTES);
        assert_eq!(current + previous, 2 * (3_000_000 + 7) + 2 * 18);
        let kept = [
            std::fs::read(rotated(&log)).expect("rotated"),
            std::fs::read(&log).expect("log"),
        ]
        .concat();
        let kept = String::from_utf8(kept).expect("text");
        assert!(kept.contains("[stdout] stdout-0\n") && kept.contains("[stdout] stdout-1\n"));
        assert_eq!(stderr_log_tail(&log, 2), "filler-line\nlast-1");
        std::fs::remove_dir_all(&directory).expect("cleanup");
    }

    #[test]
    fn bounded_line_requires_utf8_newline_and_limit() {
        let mut complete = &b"riffdbd-ready-v1\t127.0.0.1:1\n"[..];
        assert_eq!(
            read_bounded_line(&mut complete, 64).expect("line"),
            Some(("riffdbd-ready-v1\t127.0.0.1:1".to_owned(), 29))
        );

        let mut incomplete = &b"no-newline"[..];
        assert_eq!(
            read_bounded_line(&mut incomplete, 64)
                .expect_err("newline is required")
                .kind(),
            io::ErrorKind::UnexpectedEof
        );

        let mut oversized = &b"abcd\n"[..];
        assert_eq!(
            read_bounded_line(&mut oversized, 3)
                .expect_err("bound is enforced")
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn lifecycle_transition_requires_every_evidence_line_in_order() {
        let (sender, receiver) = mpsc::sync_channel(4);
        sender.send(Ok("evidence-a\t1".to_owned())).expect("a");
        sender.send(Ok("evidence-b\t2".to_owned())).expect("b");
        sender
            .send(Ok("riffdbd-ready-v1\t127.0.0.1:1".to_owned()))
            .expect("ready");
        let transition = wait_for_lifecycle_transition(
            &receiver,
            &["evidence-a\t", "evidence-b\t"],
            "riffdbd-ready-v1\t",
            Duration::from_secs(1),
        )
        .expect("complete transition");
        assert_eq!(transition.evidence_lines, 2);
        assert_eq!(transition.readiness, "riffdbd-ready-v1\t127.0.0.1:1");

        let (sender, receiver) = mpsc::sync_channel(2);
        sender.send(Ok("evidence-b\t2".to_owned())).expect("b");
        assert!(matches!(
            wait_for_lifecycle_transition(
                &receiver,
                &["evidence-a\t"],
                "riffdbd-ready-v1\t",
                Duration::from_secs(1),
            ),
            Err(ChildProcessError::UnexpectedLifecycleEvidence)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn pause_resume_and_kill_stopped_child() {
        let spec = ChildProcessSpec::new("/bin/sh")
            .expect("executable")
            .arg("-c")
            .expect("arg")
            .arg("echo ready; read line; echo after-$line")
            .expect("script");
        let mut process = ChildProcessController::spawn(&spec).expect("spawn");
        assert!(process.pid() > 0);
        let ready = process
            .wait_for_readiness("ready", Duration::from_secs(5))
            .expect("ready");
        assert_eq!(ready, "ready");
        process.pause().expect("pause");
        process.resume().expect("resume");
        process.pause().expect("pause before kill");
        let exit = process
            .kill(Duration::from_secs(5))
            .expect("kill stopped child");
        assert!(!exit.status.success());
    }
}
