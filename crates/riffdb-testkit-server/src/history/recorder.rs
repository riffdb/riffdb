//! The Rust history recorder, used by the Rust worker and the orchestrator.
//!
//! The Go, TypeScript, and Python recorders under
//! `tests/endurance_history/recorders/` write the same format with the same
//! clock; `endurance_history`'s recorder conformance test checks all four.

use super::record::{HISTORY_CLOCK, HISTORY_SCHEMA, Header, Language, Record};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write as _};
use std::path::Path;
use std::sync::Mutex;

/// Nanoseconds of `CLOCK_MONOTONIC`, the clock every recorder on the load
/// machine shares.
#[must_use]
pub fn monotonic_ns() -> u64 {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    // CLOCK_MONOTONIC is non-negative and far below 2^64 ns.
    u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

struct State {
    out: BufWriter<File>,
    last_order_ns: u64,
}

/// Appends one worker's records to its history file, in order-time order.
pub struct Recorder {
    state: Mutex<State>,
}

impl Recorder {
    /// Creates a new history file and writes its header.
    ///
    /// # Errors
    ///
    /// Fails if the file exists or cannot be written, or the worker name is
    /// malformed.
    pub fn create(path: &Path, worker: &str, language: Language) -> io::Result<Self> {
        let header = Record::Header(Header {
            schema: HISTORY_SCHEMA.into(),
            worker: worker.into(),
            language,
            clock: HISTORY_CLOCK.into(),
        });
        header.validate().map_err(invalid)?;
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut out = BufWriter::new(file);
        write_line(&mut out, &header)?;
        Ok(Self {
            state: Mutex::new(State {
                out,
                last_order_ns: 0,
            }),
        })
    }

    /// Records an operation that has just returned: `build` receives the
    /// return time, read under the lock that orders the file.
    ///
    /// # Errors
    ///
    /// Fails if the built record is malformed or cannot be written.
    pub fn finish(&self, build: impl FnOnce(u64) -> Record) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let returned = monotonic_ns().max(state.last_order_ns);
        let record = build(returned);
        Self::append(&mut state, &record)
    }

    /// Records a record whose times the caller already took.
    ///
    /// # Errors
    ///
    /// Fails if the record is malformed, would put the file out of order, or
    /// cannot be written.
    pub fn record(&self, record: &Record) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        Self::append(&mut state, record)
    }

    fn append(state: &mut State, record: &Record) -> io::Result<()> {
        if matches!(record, Record::Header(_)) {
            return Err(invalid("a header is written only once".into()));
        }
        record.validate().map_err(invalid)?;
        if let Some(order) = record.order_ns() {
            if order < state.last_order_ns {
                return Err(invalid("record is out of order-time order".into()));
            }
            state.last_order_ns = order;
        }
        write_line(&mut state.out, record)
    }

    /// Flushes buffered records to the file and the device.
    ///
    /// # Errors
    ///
    /// Fails if the flush fails.
    pub fn flush(&self) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.out.flush()?;
        state.out.get_ref().sync_data()
    }
}

fn write_line(out: &mut BufWriter<File>, record: &Record) -> io::Result<()> {
    serde_json::to_writer(&mut *out, record).map_err(io::Error::other)?;
    out.write_all(b"\n")
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn poisoned() -> io::Error {
    io::Error::other("history recorder lock poisoned")
}

/// Lowercase hex of `bytes`.
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}
