//! Closed canonicalisation for the `ADR-0428` decision 7.5 differential oracle.
//!
//! Every rule is closed and justified by `ADR-0428` decision 7.5:
//! - Request, operation, and incident IDs are minted per request.
//! - Wall times come from the deterministic test-fixtures clock.
//! - IDs that differ between databases map through a strict bijection built
//!   from the setup log; any unmapped ID fails the case.
//! - A token registry decodes `CommitToken` and `ProjectionFrontier`, mapping
//!   commit positions and event sequences to their rank among released
//!   positions (`ADR-0427` decision 5(d)) while keeping event ranks exact.
//! - An opaque cursor compares by byte length and by the canonicalised answers
//!   of resuming it to exhaustion.

use std::collections::BTreeMap;

use riffdb_types::{CommitToken, FrontierPosition, ProjectionFrontier};

use crate::TestResult;

/// Strict bijection between IDs minted in World A and World B, populated only
/// from the deterministic setup log and visible command outcomes.
///
/// Any unmapped ID observed in an answer causes the differential comparison to
/// fail (`ADR-0428` decision 7.5).
#[derive(Clone, Debug, Default)]
pub(crate) struct SetupLogBijection {
    a_to_canonical: BTreeMap<String, String>,
    b_to_canonical: BTreeMap<String, String>,
    next_slot: u64,
}

impl SetupLogBijection {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Registers one paired visible identity `(id_a, id_b)` under a deterministic
    /// canonical label (e.g. `entity:0`, `event:3`, `export:1`).
    pub(crate) fn register_pair(
        &mut self,
        kind: &str,
        id_a: impl Into<String>,
        id_b: impl Into<String>,
    ) -> TestResult<String> {
        let id_a = id_a.into();
        let id_b = id_b.into();
        if let Some(existing_a) = self.a_to_canonical.get(&id_a) {
            if self.b_to_canonical.get(&id_b) == Some(existing_a) {
                return Ok(existing_a.clone());
            }
            return Err(format!(
                "bijection violation: `{id_a}` already mapped to `{existing_a}`, cannot pair with `{id_b}`"
            )
            .into());
        }
        if let Some(existing_b) = self.b_to_canonical.get(&id_b) {
            return Err(format!(
                "bijection violation: `{id_b}` already mapped to `{existing_b}`, cannot pair with `{id_a}`"
            )
            .into());
        }
        let slot = self.next_slot;
        self.next_slot += 1;
        let canonical = format!("{kind}:{slot}");
        self.a_to_canonical.insert(id_a, canonical.clone());
        self.b_to_canonical.insert(id_b, canonical.clone());
        Ok(canonical)
    }

    /// Maps an ID observed from World A; fails closed if unmapped!
    pub(crate) fn map_a(&self, id: &str) -> TestResult<String> {
        self.a_to_canonical
            .get(id)
            .cloned()
            .ok_or_else(|| format!("unmapped ID from World A: `{id}`").into())
    }

    /// Maps an ID observed from World B; fails closed if unmapped!
    pub(crate) fn map_b(&self, id: &str) -> TestResult<String> {
        self.b_to_canonical
            .get(id)
            .cloned()
            .ok_or_else(|| format!("unmapped ID from World B: `{id}`").into())
    }
}

/// Decoded, canonicalised freshness token (`CommitToken` or `ProjectionFrontier`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CanonicalFreshnessToken {
    pub(crate) has_database_scope: bool,
    pub(crate) history_incarnation: u64,
    /// Release rank of the commit position among positions released to caller C
    /// (`None` for `FrontierPosition::BeforeFirst`).
    pub(crate) released_commit_rank: Option<usize>,
}

/// Decoded, canonicalised event position (`(commit_sequence, event_rank)`).
///
/// Commit sequence is normalised to its release rank among released commit
/// positions (`ADR-0427` decision 5(d)); `event_rank` is kept **exact**!
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CanonicalEventPosition {
    pub(crate) released_commit_rank: usize,
    pub(crate) exact_event_rank: u32,
}

/// Per-world token registry converting released commit sequences to their
/// monotonic release rank (`ADR-0428` decision 7.5).
#[derive(Clone, Debug, Default)]
pub(crate) struct TokenRegistry {
    released_commits: Vec<u64>,
}

impl TokenRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Assigns or retrieves the release rank of `commit_sequence`.
    pub(crate) fn commit_rank(&mut self, commit_sequence: u64) -> usize {
        if let Some(pos) = self
            .released_commits
            .iter()
            .position(|&seen| seen == commit_sequence)
        {
            return pos;
        }
        let rank = self.released_commits.len();
        self.released_commits.push(commit_sequence);
        rank
    }

    /// Decodes a wire `CommitToken` and maps its commit sequence to its release rank.
    pub(crate) fn canonicalise_commit_token(
        &mut self,
        bytes: &[u8],
    ) -> TestResult<CanonicalFreshnessToken> {
        let token = CommitToken::from_bytes(bytes.to_vec())
            .map_err(|err| format!("invalid CommitToken bytes: {err:?}"))?;
        let rank = self.commit_rank(token.commit_sequence().get());
        Ok(CanonicalFreshnessToken {
            has_database_scope: token.database_id().is_some(),
            history_incarnation: token.history_incarnation(),
            released_commit_rank: Some(rank),
        })
    }

    /// Decodes a wire `ProjectionFrontier` and maps its commit sequence to its release rank.
    pub(crate) fn canonicalise_projection_frontier(
        &mut self,
        bytes: &[u8],
    ) -> TestResult<CanonicalFreshnessToken> {
        let frontier = ProjectionFrontier::from_bytes(bytes.to_vec())
            .map_err(|err| format!("invalid ProjectionFrontier bytes: {err:?}"))?;
        let released_commit_rank = match frontier.position() {
            FrontierPosition::BeforeFirst => None,
            FrontierPosition::AppliedThrough(seq) => Some(self.commit_rank(seq.get())),
        };
        Ok(CanonicalFreshnessToken {
            has_database_scope: frontier.database_id().is_some(),
            history_incarnation: frontier.history_incarnation(),
            released_commit_rank,
        })
    }

    /// Canonicalises an event position `(commit_sequence, event_rank)`:
    /// commit sequence becomes its release rank; `event_rank` stays **exact**.
    pub(crate) fn canonicalise_event_position(
        &mut self,
        commit_sequence: u64,
        event_rank: u32,
    ) -> CanonicalEventPosition {
        CanonicalEventPosition {
            released_commit_rank: self.commit_rank(commit_sequence),
            exact_event_rank: event_rank,
        }
    }
}

/// Checks opaque cursor noninterference (`ADR-0428` decision 7.5):
/// - presence/absence matches,
/// - when present, opaque byte lengths match,
/// - callers then resume both cursors to exhaustion and assert equal page sequences.
pub(crate) fn assert_opaque_cursor_shape_equal(
    label: &str,
    cursor_a: Option<&[u8]>,
    cursor_b: Option<&[u8]>,
) -> TestResult<()> {
    match (cursor_a, cursor_b) {
        (None, None) => Ok(()),
        (Some(a), Some(b)) => {
            if a.len() != b.len() {
                return Err(format!(
                    "{label}: opaque cursor byte length diverged (A={}, B={})",
                    a.len(),
                    b.len()
                )
                .into());
            }
            Ok(())
        }
        (a, b) => Err(format!(
            "{label}: cursor presence diverged (A={}, B={})",
            a.is_some(),
            b.is_some()
        )
        .into()),
    }
}

/// Checks whether two hidden-row counts placed between visible rows satisfy
/// `ADR-0428` decision 7.4's ceiling-partition equivalence:
/// every `ceiling`-th hidden candidate counted from the resume point falls
/// between the same pair of visible rows.
///
/// `hidden_gaps_a` and `hidden_gaps_b` give the hidden candidate counts in each
/// gap (before visible row 0, between row 0 and row 1, ..., after last visible row).
#[must_use]
pub(crate) fn ceiling_partitions_equivalent(
    ceiling: usize,
    hidden_gaps_a: &[usize],
    hidden_gaps_b: &[usize],
) -> bool {
    if ceiling == 0 || hidden_gaps_a.len() != hidden_gaps_b.len() {
        return false;
    }
    let stops = |gaps: &[usize]| -> Vec<usize> {
        let mut out = Vec::new();
        let mut cumulative = 0_usize;
        for (gap_idx, &count) in gaps.iter().enumerate() {
            let start = cumulative;
            cumulative += count;
            let first_mult = (start / ceiling) + 1;
            let last_mult = cumulative / ceiling;
            for _ in first_mult..=last_mult {
                out.push(gap_idx);
            }
        }
        out
    };
    stops(hidden_gaps_a) == stops(hidden_gaps_b)
}

/// Canonicalised public answer across gRPC, MCP, CLI, and SDK transports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CanonicalAnswer {
    Ok(serde_json::Value),
    Error {
        code: String,
        classification: String,
        retryable: Option<bool>,
        resource: Option<String>,
    },
}

/// Asserts two canonical answers are strictly equal and neither is an
/// `InternalDefect` (`ADR-0428` decision 7.4).
pub(crate) fn assert_answers_noninterfering(
    label: &str,
    a: &CanonicalAnswer,
    b: &CanonicalAnswer,
) -> TestResult<()> {
    for (side, answer) in [("World A", a), ("World B", b)] {
        if let CanonicalAnswer::Error {
            code,
            classification,
            ..
        } = answer
            && (code.contains("INTERNAL")
                || code.contains("RDB-INT")
                || classification.contains("InternalDefect"))
        {
            return Err(format!(
                "{label}: {side} answered InternalDefect (forbidden by ADR-0428 decision 7.4): {answer:?}"
            )
            .into());
        }
    }
    if a != b {
        return Err(format!(
            "{label}: differential noninterference VIOLATION!\n  World A: {a:#?}\n  World B: {b:#?}"
        )
        .into());
    }
    Ok(())
}

/// Unit proof of all closed canonicalisation invariants (bijection failure on
/// unmapped ID, token registry commit-rank vs exact event-rank, opaque cursor
/// length check, ceiling-partition equivalence, and InternalDefect rejection).
pub(crate) fn verify_canonicaliser_invariants() -> TestResult<()> {
    // 1. Setup-log bijection rejects unmapped IDs and conflicting pairings.
    let mut bij = SetupLogBijection::new();
    let label = bij.register_pair("event", "evt-a-1", "evt-b-9")?;
    assert_eq!(bij.map_a("evt-a-1")?, label);
    assert_eq!(bij.map_b("evt-b-9")?, label);
    if bij.map_b("evt-b-hidden").is_ok() {
        return Err("unmapped ID from World B must fail bijection".into());
    }
    if bij.register_pair("event", "evt-a-1", "evt-b-other").is_ok() {
        return Err("conflicting bijection pair must fail".into());
    }

    // 2. Token registry normalises commit sequences to release rank while keeping event ranks exact.
    let db_a = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [1; 10])?;
    let db_b = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [2; 10])?;
    let tok_a = CommitToken::new_scoped(db_a, 1, riffdb_types::CommitSequence::new(5).unwrap());
    let tok_b = CommitToken::new_scoped(db_b, 1, riffdb_types::CommitSequence::new(42).unwrap());
    let mut reg_a = TokenRegistry::new();
    let mut reg_b = TokenRegistry::new();
    assert_eq!(
        reg_a.canonicalise_commit_token(tok_a.as_bytes())?,
        reg_b.canonicalise_commit_token(tok_b.as_bytes())?
    );
    let front_a = ProjectionFrontier::new_scoped(
        db_a,
        1,
        FrontierPosition::AppliedThrough(riffdb_types::CommitSequence::new(5).unwrap()),
    );
    let front_b = ProjectionFrontier::new_scoped(
        db_b,
        1,
        FrontierPosition::AppliedThrough(riffdb_types::CommitSequence::new(42).unwrap()),
    );
    assert_eq!(
        reg_a.canonicalise_projection_frontier(front_a.as_bytes())?,
        reg_b.canonicalise_projection_frontier(front_b.as_bytes())?
    );
    assert_eq!(
        reg_a.canonicalise_event_position(5, 0),
        reg_b.canonicalise_event_position(42, 0)
    );
    assert_ne!(
        reg_a.canonicalise_event_position(5, 0),
        reg_b.canonicalise_event_position(42, 1)
    );

    // 3. Opaque cursor shape check catches length divergence.
    assert_opaque_cursor_shape_equal("equal", Some(&[1, 2, 3]), Some(&[9, 8, 7]))?;
    if assert_opaque_cursor_shape_equal("diff_len", Some(&[1, 2]), Some(&[1, 2, 3])).is_ok() {
        return Err("opaque cursor length divergence must fail".into());
    }

    // 4. Ceiling-partition comparator matches equal ceiling-stop gap placement.
    assert!(ceiling_partitions_equivalent(8, &[3, 6, 1], &[2, 7, 2]));
    assert!(!ceiling_partitions_equivalent(8, &[3, 6, 1], &[9, 0, 1]));

    // 5. InternalDefect is always rejected even if both worlds produce it.
    let defect = CanonicalAnswer::Error {
        code: "INTERNAL".to_owned(),
        classification: "InternalDefect".to_owned(),
        retryable: Some(false),
        resource: None,
    };
    if assert_answers_noninterfering("defect", &defect, &defect).is_ok() {
        return Err("InternalDefect must always fail the oracle".into());
    }
    Ok(())
}
