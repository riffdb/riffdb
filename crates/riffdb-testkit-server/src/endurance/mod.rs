//! The multi-node endurance campaign harness (ADR-0386, ADR-0385 decisions 2
//! to 5, 10, 17, and 18).
//!
//! The harness has no scenarios of its own. It reads a topology description
//! as data ([`topology`]: slots, placement, disks, links), so workstation
//! containers and separate machines run the same code; it registers each
//! attempt in the evidence ledger before any machine exists ([`ledger`]),
//! enforces the phase deadlines and the machine-hour ceiling with automatic
//! teardown ([`budget`], [`attempt`]), binds the provider's own operation
//! records ([`provider`]), owns the orchestrator-only fault mechanisms
//! ([`relay`], [`fault`]), and validates the versioned manifest, catalog,
//! schedule, action results, and receipt ([`manifest`], [`catalog`],
//! [`schedule`], [`action`], [`receipt`], [`validate`]).
//!
//! No fault control, probe, or hook enters a product protocol or a release
//! binary: every fault is a relay, a device-mapper suspend, a clock step, or
//! a signal applied from outside the daemon. Every document is bounded, and
//! nothing grows with run length except digested external artifacts.

pub mod action;
pub mod attempt;
pub mod budget;
pub mod catalog;
pub mod cloud;
pub mod container;
pub mod control_plane;
pub mod disclosure;
pub mod evidence;
pub mod fault;
pub mod freeze;
pub mod gate;
pub mod gate_cloud;
mod gate_scenarios;
mod gate_scenarios_advanced;
pub mod host;
pub mod inflate;
pub mod ledger;
pub mod manifest;
pub mod observation;
pub mod provider;
pub mod receipt;
pub mod relay;
pub mod schedule;
pub mod selftest;
pub mod topology;
pub mod validate;
pub mod vocabulary;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::path::Path;

/// The schema of a topology description.
pub const TOPOLOGY_SCHEMA: &str = "riffdb.multi-node-endurance-topology/v1";
/// The schema of the run manifest.
pub const MANIFEST_SCHEMA: &str = "riffdb.multi-node-endurance-manifest/v1";
/// The schema of the scenario catalog.
pub const CATALOG_SCHEMA: &str = "riffdb.multi-node-endurance-catalog/v1";
/// The schema of the action schedule.
pub const SCHEDULE_SCHEMA: &str = "riffdb.multi-node-endurance-schedule/v1";
/// The schema of one action result line.
pub const ACTION_RESULT_SCHEMA: &str = "riffdb.multi-node-endurance-action-result/v1";
/// The schema of the attempt ledger.
pub const LEDGER_SCHEMA: &str = "riffdb.multi-node-endurance-ledger/v1";
/// The schema of the slot-keyed provider-record summary.
pub const PROVIDER_SCHEMA: &str = "riffdb.multi-node-endurance-provider-summary/v1";
/// The schema of the receipt.
pub const RECEIPT_SCHEMA: &str = "riffdb.multi-node-endurance-receipt/v1";

/// The largest document the harness reads.
pub const MAX_DOCUMENT_BYTES: u64 = 4 << 20;
/// The longest free-text field (a witness, a slot description, a detail).
pub const MAX_TEXT: usize = 256;
/// The longest identifier (a slot, a machine, a scenario, an action).
pub const MAX_ID: usize = 64;

/// One reason a document or attempt does not qualify.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Finding {
    /// The closed reason.
    pub code: FindingCode,
    /// A bounded description naming slots, phases, and scenarios only.
    pub detail: String,
}

impl Finding {
    /// A finding whose detail is cut to [`MAX_TEXT`] bytes.
    #[must_use]
    pub fn new(code: FindingCode, detail: impl Into<String>) -> Self {
        let mut detail = detail.into();
        truncate(&mut detail, MAX_TEXT);
        Self { code, detail }
    }
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.detail)
    }
}

/// Every reason the validator names; a closed set.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingCode {
    /// A document is unreadable, oversized, linked, of the wrong schema, or
    /// outside a bound.
    Malformed,
    /// A bound digest does not match the document it names.
    DigestMismatch,
    /// The schedule, catalog, or manifest drifted from one another.
    Drift,
    /// Committed evidence discloses an address, hostname, resource name,
    /// zone, project, account, credential, process argument, home path, or
    /// raw log.
    Disclosure,
    /// A topology description of the cloud kind, or one carrying a zone,
    /// address, or resource name, is committed.
    CommittedCloudTopology,
    /// The topology is not the campaign's.
    TopologyDiffers,
    /// A replica shares a machine or disk, or a slot is on the wrong machine.
    PlacementDiffers,
    /// A declared or measured duration is not the campaign's.
    DurationDiffers,
    /// A profile's replication policy is not the campaign's.
    ProfileDiffers,
    /// The fixed history phase is missing.
    HistoryPhaseMissing,
    /// The phase budget table differs from ADR-0386's.
    BudgetTableDiffers,
    /// The attempt is not in the ledger, or was registered after a machine
    /// was created.
    UnregisteredAttempt,
    /// The attempt repeats past the shared limit, or after a failure,
    /// without maintainer approval.
    RepeatLimitExceeded,
    /// The receipt's claimed classification or a summary disagrees with what
    /// the validator derives.
    ClaimDisagrees,
    /// The history oracle found a violation.
    OracleViolation,
    /// A phase ended past its deadline.
    PhaseDeadlineMissed,
    /// Provider-recorded machine-hours exceed the ceiling.
    MachineHoursExceeded,
    /// A created machine has no deletion record.
    MachineNotDeleted,
    /// The harness or infrastructure stopped the attempt, or the capacity
    /// probe failed.
    Interrupted,
    /// A machine's host validity is broken.
    HostInvalid,
    /// Preemptible capacity served a qualifying attempt.
    Preemptible,
    /// A catalog scenario is absent from the run.
    ScenarioMissing,
    /// A scenario ran without its witness.
    ScenarioUnwitnessed,
    /// A scenario was skipped although its prerequisites are closed.
    ScenarioSkipped,
    /// A scenario's prerequisite package is not closed at the source revision.
    PrerequisiteOpen,
    /// A scheduled action that should have run has no result.
    ActionMissing,
    /// A witness lies outside its action's window or phase, or a witness or
    /// evidence digest is reused across actions.
    WitnessInvalid,
    /// A receipt record (roles, phases, stop, faults) disagrees with the
    /// evidence it must follow from.
    EvidenceDisagrees,
    /// A campaign's shake-down receipt is absent, unresolvable, or not a
    /// validated shake-down of the same candidate.
    ShakeDownMissing,
    /// A database went longer than its profile's gap bound without an
    /// operation outside a fault window and its grace, or a measured hour
    /// holds fewer operations than its profile's floor.
    WorkloadSparse,
    /// A history fault's injection or recovery, placed on the wall clock by
    /// the history's clock anchor, lies outside its injecting or healing
    /// action's window, or the history's anchors disagree.
    FaultTimeDisagrees,
}

/// Lowercase hex SHA-256 of `bytes`.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    super::history::recorder::hex(&Sha256::digest(bytes))
}

/// Whether `text` is 64 lowercase hex digits.
#[must_use]
pub fn is_sha256_hex(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `text` is a bounded identifier: lowercase ASCII letters, digits,
/// `_`, `-`, and `>`, starting with a letter.
#[must_use]
pub fn is_identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_ID
        && text.as_bytes()[0].is_ascii_alphabetic()
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'>'))
}

/// Cuts `text` to at most `max` bytes on a character boundary.
pub fn truncate(text: &mut String, max: usize) {
    if text.len() > max {
        let mut end = max;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
}

/// Reads a regular, unlinked file of at most [`MAX_DOCUMENT_BYTES`].
///
/// # Errors
///
/// Fails if the file is a symlink, not a regular file, larger than the
/// bound, or unreadable.
pub fn read_bounded(path: &Path) -> io::Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        return Err(invalid("not a regular unlinked file"));
    }
    if metadata.len() > MAX_DOCUMENT_BYTES {
        return Err(invalid("document exceeds its bound"));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_DOCUMENT_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(invalid("document exceeds its bound"));
    }
    Ok(bytes)
}

/// A document's bytes and their digest.
#[derive(Clone, Debug)]
pub struct Loaded<T> {
    /// The parsed document.
    pub document: T,
    /// Lowercase hex SHA-256 of the exact bytes read.
    pub sha256: String,
}

/// Reads and parses one bounded JSON document, rejecting unknown fields
/// where its type does.
///
/// # Errors
///
/// Fails if the file cannot be read within its bound or does not parse.
pub fn load<T: DeserializeOwned>(path: &Path) -> io::Result<Loaded<T>> {
    let bytes = read_bounded(path)?;
    parse(&bytes)
}

/// Parses one bounded JSON document from bytes.
///
/// # Errors
///
/// Fails if the bytes exceed the bound or do not parse.
pub fn parse<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<Loaded<T>> {
    if bytes.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(invalid("document exceeds its bound"));
    }
    let document = serde_json::from_slice(bytes).map_err(|_| invalid("document does not parse"))?;
    Ok(Loaded {
        document,
        sha256: sha256_hex(bytes),
    })
}

/// The canonical bytes the harness writes for `value`: pretty JSON with a
/// trailing newline.
///
/// # Errors
///
/// Fails if serialization fails.
pub fn canonical_bytes<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(value).map_err(io::Error::other)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Writes `bytes` to `path` durably: a sibling temporary file, synced, then
/// renamed over the target and the directory synced.
///
/// # Errors
///
/// Fails if any step fails.
pub fn write_durably(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("a durable write needs a parent directory"))?;
    let name = path
        .file_name()
        .ok_or_else(|| invalid("a durable write needs a file name"))?;
    let mut temporary = name.to_os_string();
    temporary.push(".tmp");
    let temporary = parent.join(temporary);
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, path)?;
    File::open(parent)?.sync_all()
}

pub(crate) fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}
