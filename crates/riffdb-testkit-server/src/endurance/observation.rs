//! Bounded, redaction-safe node observations (END-007).
//!
//! The orchestrator samples every live slot at each phase boundary and
//! after each action: resident memory, data-directory bytes, the applied
//! frontier, restarts, and the workload's own counts and exact maximum
//! latencies. Each record names its slot only; the file is bound into the
//! receipt by digest and scanned for every disclosure class.

use super::{Finding, FindingCode, is_identifier, sha256_hex};
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{self, Write as _};
use std::path::Path;

/// The observation schema.
pub const OBSERVATION_SCHEMA: &str = "riffdb.multi-node-endurance-observation/v1";
/// The most observations one attempt records.
pub const MAX_OBSERVATIONS: usize = 100_000;
/// The longest observation line.
pub const MAX_LINE: usize = 2048;

/// One slot's sample.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    /// [`OBSERVATION_SCHEMA`].
    pub schema: String,
    /// The slot.
    pub slot: String,
    /// When, Unix milliseconds.
    pub at_ms: u64,
    /// Whether the daemon was running.
    pub running: bool,
    /// Resident set size, bytes.
    pub rss_bytes: Option<u64>,
    /// Bytes under the data directory (database, journal, projections).
    pub data_bytes: u64,
    /// Bytes under the backup root.
    pub backup_bytes: u64,
    /// The applied application frontier the slot reports.
    pub applied_sequence: Option<u64>,
    /// Daemon starts after the first.
    pub restarts: u32,
    /// Acknowledged writes so far (profile total).
    pub writes_ok: u64,
    /// Writes that failed or ended unknown so far (profile total).
    pub writes_failed: u64,
    /// Successful reads so far (profile total).
    pub reads_ok: u64,
    /// Failed reads so far (profile total).
    pub reads_failed: u64,
    /// The exact maximum write latency so far, microseconds.
    pub write_max_us: u64,
    /// The exact maximum read latency so far, microseconds.
    pub read_max_us: u64,
}

impl Observation {
    /// Structural and redaction findings.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        if self.schema != OBSERVATION_SCHEMA || !is_identifier(&self.slot) {
            out.push(Finding::new(
                FindingCode::Malformed,
                "an observation is malformed",
            ));
        }
        if let Ok(value) = serde_json::to_value(self) {
            out.extend(super::disclosure::scan(&value));
        }
        out
    }
}

/// Appends observations, one synced line each.
pub struct ObservationLog {
    file: File,
    count: usize,
}

impl ObservationLog {
    /// Creates a new log; an existing file is an error.
    ///
    /// # Errors
    ///
    /// Fails if the file exists or cannot be created.
    pub fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Self { file, count: 0 })
    }

    /// Appends one observation.
    ///
    /// # Errors
    ///
    /// Fails if the log is full, the line is oversized or fails its
    /// redaction check, or the write fails.
    pub fn append(&mut self, observation: &Observation) -> io::Result<()> {
        if self.count >= MAX_OBSERVATIONS || !observation.findings().is_empty() {
            return Err(super::invalid(
                "the observation log is full or the record is unsafe",
            ));
        }
        let mut line = serde_json::to_vec(observation).map_err(io::Error::other)?;
        if line.len() >= MAX_LINE {
            return Err(super::invalid("an observation line exceeds its bound"));
        }
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.file.sync_data()?;
        self.count += 1;
        Ok(())
    }
}

/// Reads an observation file: the records and the file's digest.
///
/// # Errors
///
/// Fails if the file is unreadable, oversized, or a line is malformed.
pub fn read(path: &Path) -> io::Result<(Vec<Observation>, String)> {
    let bytes = super::read_bounded(path)?;
    let mut out = Vec::new();
    for line in bytes.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        if line.len() >= MAX_LINE || out.len() >= MAX_OBSERVATIONS {
            return Err(super::invalid("an observation file exceeds its bound"));
        }
        out.push(
            serde_json::from_slice(line).map_err(|_| super::invalid("malformed observation"))?,
        );
    }
    Ok((out, sha256_hex(&bytes)))
}
