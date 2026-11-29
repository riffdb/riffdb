//! Violations, the bounded report, and the minimal counterexample.

use super::histogram::LatencySummary;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::path::PathBuf;

/// The most violations a report lists; every violation is still counted.
pub const MAX_REPORTED: usize = 64;
/// The most history lines a counterexample quotes.
pub const MAX_EXCERPT_LINES: usize = 8;
/// The most bytes of one quoted line.
pub const MAX_EXCERPT_BYTES: usize = 4096;
/// The most records one violation references.
pub const MAX_REFS: usize = 4;

/// Where a record lives: its file's index and the line's byte offset.
#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
pub struct OpRef {
    /// Index into the checked files.
    pub file: u32,
    /// Byte offset of the line.
    pub offset: u64,
}

/// Every invariant the oracle checks; a closed set.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ViolationClass {
    /// A line is malformed, out of order, or outside a bound.
    MalformedHistory,
    /// An acknowledged write is missing from a final log or a covering read.
    LostAcknowledgedWrite,
    /// A failed write was read or is in a final log.
    FailedWriteVisible,
    /// An unknown write was read and later vanished.
    UnstableUnknownWrite,
    /// A read or log holds an element no write recorded.
    PhantomWrite,
    /// One idempotency key or element has more than one effect.
    DuplicateEffect,
    /// A read or log is not a prefix of the one per-key order.
    NonPrefixRead,
    /// A linearizable read missed a write that completed before it began.
    StaleRead,
    /// A linearizable read saw a write that began after the read returned.
    FutureRead,
    /// A causal read missed a write its token covers.
    CausalReadMissingWrite,
    /// A causal read's snapshot is below its token.
    CausalTokenNotCovered,
    /// Commit order contradicts the real-time order of acknowledged writes.
    WriteOrderContradictsRealTime,
    /// Two writes share one commit sequence.
    CommitSequenceReused,
    /// A reused idempotency key with different input was not refused.
    IdempotencyInputNotRefused,
    /// Retries of one idempotency key returned different stored outcomes.
    IdempotencyOutcomeDiverged,
    /// Two primaries accepted writes.
    TwoPrimaries,
    /// A node's contract version went backwards.
    ContractVersionRegressed,
    /// A successor version was observed before its members were prepared.
    SuccessorBeforePrepared,
    /// A recorder's result class disagrees with the table.
    MisclassifiedError,
    /// An error code is outside the closed table.
    UntypedError,
    /// Live nodes' final logs differ.
    ReplicaLogsDiffer,
    /// Nodes did not reach one applied sequence within the frozen bound.
    CheckpointNotReached,
    /// Live nodes' content digests differ at a checkpoint.
    ReplicaDigestsDiffer,
    /// A projection differs from its recomputation.
    ProjectionDiffers,
    /// A committed event intent's effect was not applied exactly once.
    ConsumerEffectNotConserved,
    /// An effect was applied for an intent that never committed.
    UncommittedIntentDelivered,
    /// Outbox rows differ from committed intents at a checkpoint.
    OutboxDiffers,
    /// A consumer checkpoint moved backwards.
    ConsumerPositionRegressed,
    /// A saga ended neither terminal nor abandoned with its steps recorded.
    SagaNotTerminal,
    /// A saga conservation law does not hold.
    SagaConservationBroken,
    /// An ANN result left the caller's organization.
    AnnOutOfScope,
    /// ANN recall is below its declared target.
    AnnRecallBelowTarget,
    /// A registered follower inside its hold budget was answered `history_pruned`.
    HistoryPrunedWithinHoldBudget,
    /// A projection became invalid because of a prune.
    ProjectionInvalidatedByPrune,
    /// Profile B's accepted-loss range differs from the derived one.
    AcceptedLossRangeDiffers,
    /// A recovery exceeded its ceiling or never happened.
    RecoveryCeilingExceeded,
    /// A latency sample is outside 1 microsecond to 120 seconds.
    LatencySampleOutOfRange,
    /// A fault-free window's p99 is at or above its ceiling.
    FaultFreeLatencyAboveCeiling,
    /// A retry lies outside every observed fault window plus 60 seconds.
    UnexplainedRetry,
    /// A logical operation retried more than three times.
    RetryBudgetExceeded,
    /// One element was recorded by two operations.
    ElementReused,
    /// An element appears in a key other than the one its write named.
    ElementInWrongKey,
    /// A read lacks a write committed at or below its snapshot sequence.
    ReadSnapshotInconsistent,
    /// A response's replay flag disagrees with the attempts before it (OUT-001).
    ReplayFlagInconsistent,
    /// A typed error outside the operation, node role, and scenario the
    /// error table expects it in.
    UnexpectedError,
    /// A same-key outcome lookup disagrees with the operation's outcome.
    OutcomeLookupDisagrees,
    /// A history's profile declaration disagrees with the run manifest's
    /// binding, or names a database the manifest does not bind.
    ProfileMismatch,
}

/// One violated invariant.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Violation {
    /// The invariant.
    pub class: ViolationClass,
    /// A bounded description naming keys, elements, and sequences only.
    pub detail: String,
    /// The records involved.
    pub refs: Vec<OpRef>,
}

impl Violation {
    /// A violation referencing at most [`MAX_REFS`] records.
    #[must_use]
    pub fn new(class: ViolationClass, detail: impl Into<String>, refs: &[OpRef]) -> Self {
        let mut detail = detail.into();
        if detail.len() > 512 {
            let mut end = 512;
            while !detail.is_char_boundary(end) {
                end -= 1;
            }
            detail.truncate(end);
        }
        Self {
            class,
            detail,
            refs: refs.iter().copied().take(MAX_REFS).collect(),
        }
    }
}

/// Collects violations: the first [`MAX_REPORTED`] in full, every one counted.
#[derive(Clone, Debug, Default)]
pub struct Violations {
    listed: Vec<Violation>,
    counts: BTreeMap<ViolationClass, u64>,
}

impl Violations {
    /// Adds one violation.
    pub fn push(&mut self, violation: Violation) {
        *self.counts.entry(violation.class).or_default() += 1;
        if self.listed.len() < MAX_REPORTED {
            self.listed.push(violation);
        }
    }

    /// Whether nothing was violated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    /// The listed violations.
    #[must_use]
    pub fn listed(&self) -> &[Violation] {
        &self.listed
    }

    /// The count per class.
    #[must_use]
    pub const fn counts(&self) -> &BTreeMap<ViolationClass, u64> {
        &self.counts
    }
}

/// One five-minute latency window.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct WindowReport {
    /// The window's start on the shared clock.
    pub start_ns: u64,
    /// Whether any fault window overlaps it.
    pub faulted: bool,
    /// Acknowledged writes completed in it.
    pub writes: u64,
    /// Successful reads completed in it.
    pub reads: u64,
    /// Latency over both.
    pub latency: LatencySummary,
}

/// Operation totals.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct Totals {
    /// Write attempts.
    pub write_attempts: u64,
    /// Read attempts.
    pub read_attempts: u64,
    /// Attempts after the first of their logical operation.
    pub retries: u64,
    /// Probe writes.
    pub probes: u64,
    /// Every record, headers included.
    pub records: u64,
}

/// The checker's bounded result.
#[derive(Clone, Debug, Serialize)]
pub struct Report {
    /// `complete` or `continuous`.
    pub mode: &'static str,
    /// The checker's identity.
    pub checker: &'static str,
    /// Operation totals.
    pub totals: Totals,
    /// Violation counts per class.
    pub counts: BTreeMap<ViolationClass, u64>,
    /// The first violations, in detection order.
    pub violations: Vec<Violation>,
    /// The first violation's records, quoted from the history.
    pub counterexample: Vec<String>,
    /// Latency per five-minute window.
    pub windows: Vec<WindowReport>,
}

impl Report {
    /// Whether the history passed.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.counts.is_empty()
    }

    /// Whether any violation has `class`.
    #[must_use]
    pub fn has(&self, class: ViolationClass) -> bool {
        self.counts.contains_key(&class)
    }
}

/// Quotes the records of the first violation, bounded.
pub(crate) fn excerpt(files: &[PathBuf], violations: &[Violation]) -> io::Result<Vec<String>> {
    let Some(first) = violations.first() else {
        return Ok(Vec::new());
    };
    let mut lines = Vec::new();
    for reference in first.refs.iter().take(MAX_EXCERPT_LINES) {
        let Some(path) = files.get(reference.file as usize) else {
            continue;
        };
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(reference.offset))?;
        let mut line = Vec::new();
        BufReader::new(file)
            .take(MAX_EXCERPT_BYTES as u64)
            .read_until(b'\n', &mut line)?;
        let text = String::from_utf8_lossy(&line).trim_end().to_owned();
        lines.push(text);
    }
    Ok(lines)
}

use std::io::Read as _;
