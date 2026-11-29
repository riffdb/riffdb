//! Action results: one bounded line per executed action, carrying an
//! evidence digest, numeric frontiers, and the witness that proves the fault
//! reached its path. Exit status alone is never evidence.

use super::catalog::Catalog;
use super::{ACTION_RESULT_SCHEMA, Finding, FindingCode, MAX_TEXT, is_identifier, is_sha256_hex};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read as _, Write as _};
use std::path::Path;

/// The longest action-result line.
pub const MAX_LINE: usize = 4096;
/// The most action results one attempt may hold.
pub const MAX_RESULTS: usize = super::schedule::MAX_ACTIONS + 1024;

/// How an action ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// It ran and its observation was recorded.
    Ok,
    /// It did not run.
    Skipped,
    /// It ran and failed.
    Failed,
}

/// Why an action was skipped.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    /// A prerequisite package of its scenario is not closed.
    PrerequisiteOpen,
    /// The placement cannot carry it (a clock step on a container).
    UnsupportedPlacement,
    /// Anything else.
    Other,
}

/// The closed vocabulary of witness observations: every witness an action
/// result carries is one of these, so a witness can carry nothing else.
pub mod witness {
    /// A sever: every severed follower stayed at or below the head at the
    /// cut while the head and its peers advanced.
    pub const SEVER_STALLED: &str =
        "each severed follower's applied frontier stalled below the primary head";
    /// A heal or restart of a follower: a causal read at it reached the head.
    pub const FOLLOWER_CAUGHT_UP: &str = "a causal read at the follower reached the primary head";
    /// A heal of every link: every follower served a causal read at the head.
    pub const ALL_CAUGHT_UP: &str = "every follower served a causal read at the head";
    /// A delay: the delayed follower trailed the head.
    pub const DELAY_TRAILED: &str = "the delayed follower trailed the primary head";
    /// A kill: the daemon exited with `SIGKILL`'s status.
    pub const KILLED: &str = "the daemon exited with SIGKILL's status";
    /// A stop: the daemon did not answer health.
    pub const STOPPED: &str = "the stopped daemon did not answer health";
    /// A resume: the daemon answered health.
    pub const RESUMED: &str = "the resumed daemon answered health";
    /// A stall: the daemon answered health after resuming.
    pub const STALL_RESUMED: &str = "the stalled daemon answered health after resuming";
    /// A restart of the primary: it acknowledged a write.
    pub const PRIMARY_WRITES: &str = "the restarted primary acknowledged a write";
    /// Every observation.
    pub const VOCABULARY: &[&str] = &[
        SEVER_STALLED,
        FOLLOWER_CAUGHT_UP,
        ALL_CAUGHT_UP,
        DELAY_TRAILED,
        KILLED,
        STOPPED,
        RESUMED,
        STALL_RESUMED,
        PRIMARY_WRITES,
    ];
}

/// The observation proving the fault reached its path.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Witness {
    /// What was observed, bounded and redaction-safe.
    pub observation: String,
    /// When, in Unix milliseconds.
    pub observed_ms: u64,
}

/// One action's result.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ActionResult {
    /// [`ACTION_RESULT_SCHEMA`].
    pub schema: String,
    /// The action's identifier.
    pub action: String,
    /// The scenario it served, if any.
    pub scenario: Option<String>,
    /// The action's kind.
    pub kind: String,
    /// The targeted slot, if any.
    pub slot: Option<String>,
    /// The links it named.
    pub links: Vec<String>,
    /// When it started, Unix milliseconds.
    pub started_ms: u64,
    /// When it finished, Unix milliseconds.
    pub finished_ms: u64,
    /// How it ended.
    pub outcome: Outcome,
    /// Why it was skipped.
    pub skipped: Option<SkipReason>,
    /// SHA-256 of the bounded evidence observed.
    pub evidence_sha256: String,
    /// The relevant frontier before the action.
    pub before: Option<u64>,
    /// The relevant frontier after it.
    pub after: Option<u64>,
    /// Its witness.
    pub witness: Option<Witness>,
}

impl ActionResult {
    /// Structural findings for one line.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let ok = self.schema == ACTION_RESULT_SCHEMA
            && is_identifier(&self.action)
            && is_identifier(&self.kind)
            && self.slot.as_deref().is_none_or(is_identifier)
            && self.links.len() <= super::schedule::MAX_PARTITION_LINKS
            && self.links.iter().all(|l| is_identifier(l))
            && self.finished_ms >= self.started_ms
            && is_sha256_hex(&self.evidence_sha256)
            && (self.outcome == Outcome::Skipped) == self.skipped.is_some()
            && self.witness.as_ref().is_none_or(|w| {
                w.observation.len() <= MAX_TEXT
                    && witness::VOCABULARY.contains(&w.observation.as_str())
            });
        if ok {
            Vec::new()
        } else {
            vec![Finding::new(
                FindingCode::Malformed,
                format!("action result {:.64} is malformed", self.action),
            )]
        }
    }
}

/// Appends action results, one line each, synced.
pub struct ActionLog {
    out: File,
    count: usize,
}

impl ActionLog {
    /// Creates a new action-result file.
    ///
    /// # Errors
    ///
    /// Fails if the file exists or cannot be created.
    pub fn create(path: &Path) -> io::Result<Self> {
        let out = File::options().write(true).create_new(true).open(path)?;
        Ok(Self { out, count: 0 })
    }

    /// Appends one result.
    ///
    /// # Errors
    ///
    /// Fails if the result is malformed, oversized, past the bound, or
    /// cannot be written.
    pub fn append(&mut self, result: &ActionResult) -> io::Result<()> {
        if !result.findings().is_empty() || self.count >= MAX_RESULTS {
            return Err(super::invalid("malformed or excess action result"));
        }
        let mut line = serde_json::to_vec(result).map_err(io::Error::other)?;
        if line.len() > MAX_LINE {
            return Err(super::invalid("action result line exceeds its bound"));
        }
        line.push(b'\n');
        self.out.write_all(&line)?;
        self.out.sync_data()?;
        self.count += 1;
        Ok(())
    }
}

/// Every result in an action-result file and the file's digest.
///
/// # Errors
///
/// Fails if the file is unreadable, a line is oversized or malformed, or the
/// file holds too many lines.
pub fn read(path: &Path) -> io::Result<(Vec<ActionResult>, String)> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut digest = Sha256::new();
    let mut results = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = (&mut reader)
            .take(MAX_LINE as u64 + 1)
            .read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        if line.len() > MAX_LINE || !line.ends_with(b"\n") || results.len() >= MAX_RESULTS {
            return Err(super::invalid("action result line exceeds its bound"));
        }
        digest.update(&line);
        let result: ActionResult = serde_json::from_slice(&line[..line.len() - 1])
            .map_err(|_| super::invalid("action result does not parse"))?;
        results.push(result);
    }
    Ok((results, crate::history::recorder::hex(&digest.finalize())))
}

/// One scenario's coverage, derived from the schedule's runs and the action
/// results (ADR-0385 decision 11 counts runs, not actions).
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    /// The scenario.
    pub id: String,
    /// Runs whose every action ran.
    pub runs: u32,
    /// Runs whose every action ran with its witness recorded.
    pub witnessed: u32,
    /// Runs with an action skipped for an open prerequisite.
    pub skipped_prerequisite: u32,
    /// Runs with an action skipped for any other reason, failed, or absent.
    pub skipped_other: u32,
}

/// Each catalog scenario's coverage, in catalog order.
#[must_use]
pub fn coverage(
    catalog: &Catalog,
    schedule: &super::schedule::Schedule,
    results: &[ActionResult],
) -> Vec<Coverage> {
    let by_action: BTreeMap<&str, &ActionResult> =
        results.iter().map(|r| (r.action.as_str(), r)).collect();
    let mut runs: BTreeMap<(&str, u32), Vec<Option<&ActionResult>>> = BTreeMap::new();
    for scheduled in &schedule.actions {
        if let (Some(scenario), Some(run)) = (scheduled.scenario.as_deref(), scheduled.run) {
            runs.entry((scenario, run))
                .or_default()
                .push(by_action.get(scheduled.id.as_str()).copied());
        }
    }
    catalog
        .scenarios
        .iter()
        .map(|s| {
            let mut entry = Coverage {
                id: s.id.clone(),
                ..Coverage::default()
            };
            for ((_, _), results) in runs.range((s.id.as_str(), 0)..=(s.id.as_str(), u32::MAX)) {
                let prerequisite = results.iter().any(|r| {
                    r.is_some_and(|r| {
                        r.outcome == Outcome::Skipped
                            && r.skipped == Some(SkipReason::PrerequisiteOpen)
                    })
                });
                let ran = results
                    .iter()
                    .all(|r| r.is_some_and(|r| r.outcome == Outcome::Ok));
                if prerequisite {
                    entry.skipped_prerequisite += 1;
                } else if ran {
                    entry.runs += 1;
                    if results
                        .iter()
                        .all(|r| r.is_some_and(|r| r.witness.is_some()))
                    {
                        entry.witnessed += 1;
                    }
                } else {
                    entry.skipped_other += 1;
                }
            }
            entry
        })
        .collect()
}
