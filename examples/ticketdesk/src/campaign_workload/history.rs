//! Lock-ordered JSONL history writer for `riffdb.multi-node-endurance-history/v1`.
//!
//! Writes the exact wire format validated by `riffdb_testkit_server::history`
//! using Linux `CLOCK_MONOTONIC` (matching the Go, TypeScript, and Python
//! recorders in `tests/endurance_history/recorders/`), without pulling
//! `test-fixtures` into default workspace crates.

use riffdb_client_rust::{ApplicationClientError, ClientError};
use riffdb_errors::ApplicationErrorCode;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write as _};
use std::path::Path;
use std::sync::Mutex;

/// Schema version matching `riffdb_testkit_server::history::record::HISTORY_SCHEMA`.
pub const HISTORY_SCHEMA: &str = "riffdb.multi-node-endurance-history/v1";
/// Clock name matching `riffdb_testkit_server::history::record::HISTORY_CLOCK`.
pub const HISTORY_CLOCK: &str = "linux-clock-monotonic-ns";
/// Client-side pre-send error code recognized by the history oracle.
pub const CLIENT_NOT_SUBMITTED: &str = "client.not_submitted";

/// Nanoseconds of `CLOCK_MONOTONIC`, matching the Go/TS/Python recorders.
#[must_use]
pub fn monotonic_ns() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
        u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000
            + u64::try_from(now.tv_nsec).unwrap_or(0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        unix_ns()
    }
}

fn unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Paired reading of `CLOCK_MONOTONIC` and the wall clock.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct ClockAnchor {
    /// Nanoseconds of `CLOCK_MONOTONIC`.
    pub monotonic_ns: u64,
    /// Unix nanoseconds of the wall clock.
    pub unix_ns: u64,
}

/// Samples a [`ClockAnchor`] by bracketing the wall-clock reading with two
/// monotonic readings.
#[must_use]
pub fn anchor_now() -> ClockAnchor {
    let before = monotonic_ns();
    let unix_ns = unix_ns();
    let after = monotonic_ns();
    ClockAnchor {
        monotonic_ns: before + (after.saturating_sub(before)) / 2,
        unix_ns,
    }
}

/// Lowercase hex SHA-256 of `bytes`.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Maps a [`ClientError`] to its closed typed error code for history records.
#[must_use]
pub fn client_error_code(error: &ClientError) -> &'static str {
    match error {
        ClientError::Application(err) => err.code().as_str(),
        ClientError::Public(err) => err
            .application_code_hint()
            .unwrap_or_else(|| ApplicationErrorCode::from_public_kind(err.kind()))
            .as_str(),
        ClientError::Tls(_) | ClientError::IdentifierGeneration(_) => CLIENT_NOT_SUBMITTED,
        ClientError::ConnectionFailure
        | ClientError::DetailsFree(_)
        | ClientError::Protocol(_)
        | ClientError::OutcomeUnknown(_) => ApplicationErrorCode::OutcomeUnknown.as_str(),
    }
}

/// Maps an [`ApplicationClientError`] to its closed typed error code and result class.
#[must_use]
pub fn app_error_class(error: &ApplicationClientError) -> (&'static str, &'static str) {
    let code = match error {
        ApplicationClientError::Client(client) => client_error_code(client),
        ApplicationClientError::InvalidInput
        | ApplicationClientError::InvalidResponse
        | ApplicationClientError::IdentifierUnavailable => CLIENT_NOT_SUBMITTED,
    };
    let class = riffdb_errors::APPLICATION_ERROR_CODES
        .iter()
        .find(|entry| entry.as_str() == code)
        .map_or("failed", |entry| {
            if entry.recovery_action()
                == riffdb_errors::ApplicationRecoveryAction::ResolveWithSameIdempotencyKey
            {
                "unknown"
            } else {
                "failed"
            }
        });
    (class, code)
}

#[derive(Serialize)]
struct HeaderLine<'a> {
    kind: &'static str,
    schema: &'static str,
    worker: &'a str,
    language: &'a str,
    clock: &'static str,
    anchor: ClockAnchor,
}

/// One element in a per-key read's tail window.
#[derive(Clone, Debug, Serialize)]
pub struct TailEntry {
    /// 1-based position in the key's log.
    pub position: u64,
    /// Globally unique element identifier.
    pub element: String,
}

/// One projection digest and its independent recomputation.
#[derive(Clone, Debug, Serialize)]
pub struct ProjectionDigest {
    /// Projection name.
    pub name: String,
    /// Digest of the served projection.
    pub digest: String,
    /// Digest of the independent recomputation.
    pub recomputed_digest: String,
}

/// One node's summary at a quiescent checkpoint.
#[derive(Clone, Debug, Serialize)]
pub struct CheckpointNode {
    /// Slot name.
    pub node: String,
    /// Common applied sequence.
    pub applied_sequence: u64,
    /// Digest of exported authoritative content.
    pub content_digest: String,
    /// Projection digests.
    pub projections: Vec<ProjectionDigest>,
}

/// One returned ANN hit for an `ann` history record.
#[derive(Clone, Debug, Serialize)]
pub struct AnnHit {
    /// Returned row identifier.
    pub id: String,
    /// Organization identifier of the returned row.
    pub organization: String,
}

struct WriterState {
    out: BufWriter<File>,
    last_order_ns: u64,
}

/// Thread-safe, return-time-ordered writer for one worker's history file.
pub struct HistoryWriter {
    state: Mutex<WriterState>,
}

impl HistoryWriter {
    /// Creates a new history file and writes its header.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file already exists or cannot be written.
    pub fn create(path: &Path, worker: &str, language: &str) -> io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut out = BufWriter::new(file);
        let header = HeaderLine {
            kind: "header",
            schema: HISTORY_SCHEMA,
            worker,
            language,
            clock: HISTORY_CLOCK,
            anchor: anchor_now(),
        };
        serde_json::to_writer(&mut out, &header).map_err(io::Error::other)?;
        out.write_all(b"\n")?;
        Ok(Self {
            state: Mutex::new(WriterState {
                out,
                last_order_ns: 0,
            }),
        })
    }

    /// Writes an operation record taking its return time under the ordering lock.
    ///
    /// # Errors
    ///
    /// Returns an I/O error on serialization or write failure.
    pub fn finish<T: Serialize>(&self, build: impl FnOnce(u64) -> T) -> io::Result<u64> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("history writer lock poisoned"))?;
        let returned = monotonic_ns().max(state.last_order_ns);
        let record = build(returned);
        serde_json::to_writer(&mut state.out, &record).map_err(io::Error::other)?;
        state.out.write_all(b"\n")?;
        state.last_order_ns = returned;
        Ok(returned)
    }

    /// Writes an already-timestamped record with an optional order timestamp.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `order_ns` regresses or the write fails.
    pub fn write_record<T: Serialize>(&self, record: &T, order_ns: Option<u64>) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("history writer lock poisoned"))?;
        if let Some(order) = order_ns {
            if order < state.last_order_ns {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "record is out of order-time order",
                ));
            }
            state.last_order_ns = order;
        }
        serde_json::to_writer(&mut state.out, record).map_err(io::Error::other)?;
        state.out.write_all(b"\n")
    }

    /// Flushes buffered lines and syncs the underlying file.
    ///
    /// # Errors
    ///
    /// Returns an I/O error on flush or sync failure.
    pub fn flush(&self) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("history writer lock poisoned"))?;
        state.out.flush()?;
        state.out.get_ref().sync_data()
    }
}
