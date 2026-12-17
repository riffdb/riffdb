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
    /// A clock step: the node stepped its wall clock and resumed time synchronisation.
    pub const CLOCK_STEPPED: &str =
        "the node's wall clock stepped and time synchronisation resumed cleanly";
    /// A restart of the primary: it acknowledged a write.
    pub const PRIMARY_WRITES: &str = "the restarted primary acknowledged a write";
    /// History pre-phase completed within its bound.
    pub const HISTORY_PRE_PHASE_COMPLETE: &str =
        "the history pre-phase completed and acknowledged a quorum write";
    /// Older peer protocol rejected fail-closed.
    pub const OLDER_PEER_REFUSED: &str = "the candidate refused the older peer fail-closed";
    /// History oracle verified pre-phase rows and outcomes.
    pub const HISTORY_ORACLE_VERIFIED: &str =
        "the history oracle verified authoritative state and stored outcomes";
    /// Online retention prune advanced the watermark across replicas.
    pub const RETENTION_WATERMARK_ADVANCED: &str =
        "the retention watermark advanced without pruning held followers";
    /// Fresh follower bootstrapped from a pruned primary and served reads.
    pub const PRUNED_FOLLOWER_BOOTSTRAPPED: &str =
        "the replacement follower bootstrapped from the pruned primary and served reads";
    /// Follower held behind its hold budget degraded primary hold health typed.
    pub const HOLD_BUDGET_DEGRADED: &str =
        "primary hold health degraded typed while retention held behind the follower frontier";
    /// Over-bound projection held prune with a typed reason naming the projection.
    pub const PROJECTION_PRUNE_HELD: &str =
        "retention held with a typed reason naming the over-bound projection";
    /// Two-phase contract migration observed prepared quorum before activation.
    pub const MIGRATION_PREPARED_ACTIVATED: &str =
        "migration status reported prepared members before activation";
    /// Contract migration phase was observed before a kill or restart.
    pub const MIGRATION_PHASE_OBSERVED: &str =
        "migration status reported the active phase before fault injection";
    /// Partitioned migration proposal withdrew at its deadline and retried cleanly.
    pub const MIGRATION_WITHDRAWN_RETRIED: &str =
        "the partitioned proposal withdrew at its deadline and the retry activated";
    /// Role and row-policy narrowing refused without acknowledgement and applied with it.
    pub const POLICY_ACK_REFUSED_THEN_APPLIED: &str =
        "unacknowledged policy narrowing was refused typed and acknowledged narrowing activated";
    /// Pause, resume, and abort of a migration observed across restarts.
    pub const MIGRATION_PAUSE_ABORT_OBSERVED: &str =
        "migration pause, resume, and abort states persisted across restarts";
    /// Offline contract apply refused requests until quorum held the cutover.
    pub const OFFLINE_APPLY_QUORUM_ADMITTED: &str =
        "requests stayed refused until quorum held the offline cutover";
    /// Lossless switchover completed and former primary reattached by delta.
    pub const SWITCHOVER_REATTACHED: &str =
        "lossless switchover completed and the former primary reattached by delta";
    /// Profile B fence and accepted-loss promotion matched the oracle's non-zero RPO.
    pub const PROFILE_B_PROMOTION_RPO_MATCHED: &str =
        "profile B fence and accepted-loss promotion matched the non-zero follower-frontier RPO";
    /// Joint membership change and retirement receipt completed under load.
    pub const MEMBERSHIP_CHANGED_AND_RETIRED: &str =
        "membership replaced the voter with the learner and retired the removed registration";
    /// Promoted node restarted without a promotion validation walk.
    pub const RESTART_WITHOUT_VALIDATION_WALK: &str =
        "the promoted node restarted without a promotion validation walk";
    /// Deposed primary refused as diverged and rejoined via rebootstrap.
    pub const DIVERGED_REFUSED_AND_REBOOTSTRAPPED: &str =
        "the diverged former primary was refused typed and rejoined via rebootstrap";
    /// Saga parked on revoked capability and cancelled cleanly.
    pub const SAGA_PARKED_THEN_CANCELLED: &str =
        "the parked saga cancelled cleanly with compensation verified";
    /// Saga resume succeeded with narrowed capability and denied wider scope.
    pub const SAGA_SCOPE_ENFORCED: &str =
        "saga resume accepted narrowed scope and denied widened scope";
    /// Saga compensation ran under pinned capability after starting capability expiry.
    pub const SAGA_EXPIRED_COMPENSATED: &str =
        "saga compensation completed after the starting capability expired";
    /// Uncompensable saga parked and operator abandon recorded uncompensated steps.
    pub const SAGA_ABANDON_RECORDED: &str =
        "operator abandon recorded the parked saga's uncompensated steps";
    /// Superseded saga step committed once across failover incarnations.
    pub const SAGA_STEP_COMMITTED_ONCE: &str =
        "the superseded saga step committed once across failover incarnations";
    /// Capability naming the reserved saga namespace was refused typed.
    pub const SAGA_RESERVED_NAMESPACE_REFUSED: &str =
        "the reserved saga capability namespace was refused typed";
    /// Client recovered the stored outcome by same-key lookup.
    pub const CLIENT_OUTCOME_RECOVERED: &str =
        "same-key lookup recovered the committed stored outcome";
    /// Reused idempotency key with different input was refused typed.
    pub const IDEMPOTENCY_CONFLICT_REFUSED: &str =
        "same idempotency key with different input was refused typed with no second effect";
    /// Causal token from prior incarnation refused after failover and honoured after switchover.
    pub const INCARNATION_TOKEN_ENFORCED: &str =
        "prior-incarnation token was refused after failover and honoured after switchover";
    /// Redelivered consumer command replayed the stored outcome across failover.
    pub const CONSUMER_REDELIVERED_REPLAY: &str =
        "consumer redelivery replayed the stored outcome across failover";
    /// Hosted MCP session exceeded its rate bucket while peer sessions stayed unaffected.
    pub const MCP_RATE_LIMITED: &str =
        "hosted MCP returned typed rate limit while peer sessions stayed healthy";
    /// Hosted MCP terminated a session after five rejected authentication attempts.
    pub const MCP_SESSION_TERMINATED: &str =
        "hosted MCP terminated the session after five failed authentication attempts";
    /// Hosted MCP session lifecycle endings were observed.
    pub const MCP_SESSION_LIFECYCLES_OBSERVED: &str =
        "hosted MCP session expiry and explicit deletion were observed";
    /// Hosted MCP sessions failed typed on killed primary and re-established on promoted node.
    pub const MCP_SESSIONS_REESTABLISHED: &str =
        "hosted MCP sessions re-established on the promoted primary";
    /// Online backup restored into an empty target at the exact backup frontier.
    pub const BACKUP_RESTORED_AT_FRONTIER: &str =
        "online backup verified and restored at the exact backup frontier";
    /// Fresh follower bootstrapped from a restored node.
    pub const RESTORED_FOLLOWER_BOOTSTRAPPED: &str =
        "a fresh follower bootstrapped from the restored node";
    /// Corrupt, incomplete, and foreign backups were refused before target replacement.
    pub const INVALID_BACKUPS_REFUSED: &str =
        "corrupt, incomplete, and foreign backups were refused before target replacement";
    /// Backup retirement held the retained-artifact bound through a receipted operation.
    pub const BACKUP_RETIREMENT_RECEIPTED: &str =
        "backup retirement issued its receipt within the retained-artifact bound";
    /// Leaf certificate renewed without restart and clients observed the new serial.
    pub const CERT_LEAF_RENEWED: &str =
        "clients observed a renewed leaf serial under the same CA without restart";
    /// Node restarted after certificate renewal and served the renewed leaf serial.
    pub const CERT_RENEWED_AFTER_RESTART: &str =
        "the restarted node served the renewed leaf serial under the same CA";
    /// Node with missing CA file failed closed at start.
    pub const CERT_MISSING_CA_REFUSED: &str =
        "a node with a missing CA file failed closed at start";
    /// Graceful rolling restart brought every node back ready.
    pub const ROLLING_RESTART_READY: &str =
        "every node completed graceful rolling restart and reported ready";
    /// Quiescent checkpoint converged every live replica to one common digest.
    pub const QUIESCENT_CHECKPOINT_MATCHED: &str =
        "every live replica converged to one common sequence and content digest";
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
        CLOCK_STEPPED,
        PRIMARY_WRITES,
        HISTORY_PRE_PHASE_COMPLETE,
        OLDER_PEER_REFUSED,
        HISTORY_ORACLE_VERIFIED,
        RETENTION_WATERMARK_ADVANCED,
        PRUNED_FOLLOWER_BOOTSTRAPPED,
        HOLD_BUDGET_DEGRADED,
        PROJECTION_PRUNE_HELD,
        MIGRATION_PREPARED_ACTIVATED,
        MIGRATION_PHASE_OBSERVED,
        MIGRATION_WITHDRAWN_RETRIED,
        POLICY_ACK_REFUSED_THEN_APPLIED,
        MIGRATION_PAUSE_ABORT_OBSERVED,
        OFFLINE_APPLY_QUORUM_ADMITTED,
        SWITCHOVER_REATTACHED,
        PROFILE_B_PROMOTION_RPO_MATCHED,
        MEMBERSHIP_CHANGED_AND_RETIRED,
        RESTART_WITHOUT_VALIDATION_WALK,
        DIVERGED_REFUSED_AND_REBOOTSTRAPPED,
        SAGA_PARKED_THEN_CANCELLED,
        SAGA_SCOPE_ENFORCED,
        SAGA_EXPIRED_COMPENSATED,
        SAGA_ABANDON_RECORDED,
        SAGA_STEP_COMMITTED_ONCE,
        SAGA_RESERVED_NAMESPACE_REFUSED,
        CLIENT_OUTCOME_RECOVERED,
        IDEMPOTENCY_CONFLICT_REFUSED,
        INCARNATION_TOKEN_ENFORCED,
        CONSUMER_REDELIVERED_REPLAY,
        MCP_RATE_LIMITED,
        MCP_SESSION_TERMINATED,
        MCP_SESSION_LIFECYCLES_OBSERVED,
        MCP_SESSIONS_REESTABLISHED,
        BACKUP_RESTORED_AT_FRONTIER,
        RESTORED_FOLLOWER_BOOTSTRAPPED,
        INVALID_BACKUPS_REFUSED,
        BACKUP_RETIREMENT_RECEIPTED,
        CERT_LEAF_RENEWED,
        CERT_RENEWED_AFTER_RESTART,
        CERT_MISSING_CA_REFUSED,
        ROLLING_RESTART_READY,
        QUIESCENT_CHECKPOINT_MATCHED,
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
