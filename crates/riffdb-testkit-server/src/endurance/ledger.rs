//! The evidence ledger of attempts (ADR-0385 decision 17, ADR-0386
//! decision 4).
//!
//! Every attempt is registered, durably, before its machines are created,
//! and every registered attempt counts. Attempt numbers are never reused.
//! `invalid_host`, `interrupted`, `over_budget`, and a `partial` caused by
//! anything but an open prerequisite share one limit: at most two repeats
//! per release candidate without a product change; a third needs maintainer
//! approval, recorded in the ledger. A `failed` attempt is repeated only
//! after a product change (a new candidate) or a maintainer decision.

use super::manifest::AttemptKind;
use super::validate::{Classification, PartialCause};
use super::{
    Finding, FindingCode, LEDGER_SCHEMA, MAX_TEXT, canonical_bytes, invalid, is_sha256_hex,
    write_durably,
};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;

/// The most entries a ledger may hold.
pub const MAX_ENTRIES: usize = 4096;
/// Repeats allowed under the shared limit without maintainer approval.
pub const SHARED_REPEAT_LIMIT: usize = 2;
/// Failed calibrations repeated without maintainer approval (ADR-0386
/// decision 5).
pub const CALIBRATION_REPEAT_LIMIT: usize = 1;

/// A recorded attempt's validated outcome.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerOutcome {
    /// Its classification.
    pub class: Classification,
    /// For `partial`, its cause.
    pub partial_cause: Option<PartialCause>,
}

impl LedgerOutcome {
    /// Whether the outcome counts toward the shared repeat limit.
    #[must_use]
    pub fn counts_toward_shared_limit(&self) -> bool {
        match self.class {
            Classification::InvalidHost
            | Classification::Interrupted
            | Classification::OverBudget => true,
            Classification::Partial => self.partial_cause != Some(PartialCause::PrerequisiteOpen),
            _ => false,
        }
    }
}

/// One registered attempt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// The attempt number; unique and sequential across the ledger.
    pub attempt: u32,
    /// What it is for.
    pub kind: AttemptKind,
    /// SHA-256 of the candidate's release artifact.
    pub candidate_sha256: String,
    /// When it was registered, Unix milliseconds.
    pub registered_ms: u64,
    /// The documents frozen at registration; the attempt is sealed and
    /// validated against these and no others.
    pub frozen: Frozen,
    /// The maintainer's approval of a repeat past the limit, quoting where
    /// and when it was given.
    pub maintainer_approval: Option<String>,
    /// Its validated outcome, once known.
    pub outcome: Option<LedgerOutcome>,
}

/// The digests of the documents an attempt froze at registration.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Frozen {
    /// The manifest.
    pub manifest_sha256: String,
    /// The catalog.
    pub catalog_sha256: String,
    /// The schedule.
    pub schedule_sha256: String,
}

impl Frozen {
    fn well_formed(&self) -> bool {
        is_sha256_hex(&self.manifest_sha256)
            && is_sha256_hex(&self.catalog_sha256)
            && is_sha256_hex(&self.schedule_sha256)
    }
}

/// The ledger.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    /// [`LEDGER_SCHEMA`].
    pub schema: String,
    /// Every attempt, in registration order.
    pub entries: Vec<Entry>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            schema: LEDGER_SCHEMA.into(),
            entries: Vec::new(),
        }
    }
}

impl Ledger {
    /// Loads a ledger, or an empty one if the file does not exist.
    ///
    /// # Errors
    ///
    /// Fails if an existing file is unreadable or malformed.
    pub fn load_or_empty(path: &Path) -> io::Result<Self> {
        match std::fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error),
            Ok(_) => {
                let ledger: Self = super::load(path)?.document;
                if !ledger.findings().is_empty() {
                    return Err(invalid("the ledger is malformed"));
                }
                Ok(ledger)
            }
        }
    }

    /// Registers a new attempt durably and returns its entry. The caller
    /// creates no machine before this returns.
    ///
    /// # Errors
    ///
    /// Fails if the ledger is unreadable, full, or cannot be written.
    pub fn register(
        path: &Path,
        kind: AttemptKind,
        candidate_sha256: &str,
        frozen: Frozen,
        registered_ms: u64,
        maintainer_approval: Option<String>,
    ) -> io::Result<Entry> {
        let mut ledger = Self::load_or_empty(path)?;
        if ledger.entries.len() >= MAX_ENTRIES
            || !is_sha256_hex(candidate_sha256)
            || !frozen.well_formed()
        {
            return Err(invalid(
                "the ledger is full or the candidate digest is malformed",
            ));
        }
        let attempt =
            u32::try_from(ledger.entries.len() + 1).map_err(|_| invalid("ledger full"))?;
        let entry = Entry {
            attempt,
            kind,
            candidate_sha256: candidate_sha256.into(),
            registered_ms,
            frozen,
            maintainer_approval,
            outcome: None,
        };
        ledger.entries.push(entry.clone());
        if !ledger.findings().is_empty() {
            return Err(invalid("the registration would make the ledger malformed"));
        }
        write_durably(path, &canonical_bytes(&ledger)?)?;
        Ok(entry)
    }

    /// Records an attempt's validated outcome once.
    ///
    /// # Errors
    ///
    /// Fails if the attempt is unknown or already has an outcome.
    pub fn record_outcome(path: &Path, attempt: u32, outcome: LedgerOutcome) -> io::Result<()> {
        let mut ledger = Self::load_or_empty(path)?;
        let entry = ledger
            .entries
            .iter_mut()
            .find(|e| e.attempt == attempt)
            .ok_or_else(|| invalid("unregistered attempt"))?;
        if entry.outcome.is_some() {
            return Err(invalid("the attempt's outcome is already recorded"));
        }
        entry.outcome = Some(outcome);
        write_durably(path, &canonical_bytes(&ledger)?)
    }

    /// The entry of `attempt`.
    #[must_use]
    pub fn entry(&self, attempt: u32) -> Option<&Entry> {
        self.entries.iter().find(|e| e.attempt == attempt)
    }

    /// Structural findings: schema, sequential numbering, bounds.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        if self.schema != LEDGER_SCHEMA || self.entries.len() > MAX_ENTRIES {
            out.push(Finding::new(
                FindingCode::Malformed,
                "ledger schema or size is wrong",
            ));
        }
        for (index, entry) in self.entries.iter().enumerate() {
            if usize::try_from(entry.attempt).ok() != Some(index + 1)
                || !is_sha256_hex(&entry.candidate_sha256)
                || !entry.frozen.well_formed()
                || entry.maintainer_approval.as_ref().is_some_and(|a| {
                    a.len() > MAX_TEXT || !super::disclosure::is_maintainer_approval(a)
                })
            {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    format!("ledger entry {} is malformed or out of sequence", index + 1),
                ));
            }
        }
        if let Ok(value) = serde_json::to_value(self) {
            out.extend(super::disclosure::scan(&value));
        }
        out
    }

    /// Whether `attempt` may run under the repeat rules: findings if it
    /// repeats past the shared limit, after a failure, or (for calibration)
    /// past one failed calibration, without maintainer approval.
    #[must_use]
    pub fn repeat_findings(&self, attempt: u32) -> Vec<Finding> {
        let Some(entry) = self.entry(attempt) else {
            return vec![Finding::new(
                FindingCode::UnregisteredAttempt,
                format!("attempt {attempt} is not in the ledger"),
            )];
        };
        // A shake-down never qualifies and is a developer's routine run.
        if entry.maintainer_approval.is_some() || entry.kind == AttemptKind::ShakeDown {
            return Vec::new();
        }
        let earlier = self
            .entries
            .iter()
            .filter(|e| {
                e.attempt < attempt
                    && e.kind == entry.kind
                    && e.candidate_sha256 == entry.candidate_sha256
            })
            .collect::<Vec<_>>();
        let mut out = Vec::new();
        if entry.kind == AttemptKind::Calibration {
            let failed = earlier
                .iter()
                .filter(|e| {
                    e.outcome
                        .is_none_or(|o| o.class != Classification::ShakeDown)
                })
                .count();
            if failed > CALIBRATION_REPEAT_LIMIT {
                out.push(Finding::new(
                    FindingCode::RepeatLimitExceeded,
                    format!("calibration attempt {attempt} repeats a failed calibration twice without approval"),
                ));
            }
            return out;
        }
        if earlier
            .iter()
            .any(|e| e.outcome.is_some_and(|o| o.class == Classification::Failed))
        {
            out.push(Finding::new(
                FindingCode::RepeatLimitExceeded,
                format!("attempt {attempt} repeats a failed attempt without a product change or maintainer decision"),
            ));
        }
        let shared = earlier
            .iter()
            .filter(|e| e.outcome.is_none_or(|o| o.counts_toward_shared_limit()))
            .count();
        if shared > SHARED_REPEAT_LIMIT {
            out.push(Finding::new(
                FindingCode::RepeatLimitExceeded,
                format!(
                    "attempt {attempt} is a third repeat under the shared limit without approval"
                ),
            ));
        }
        out
    }
}
