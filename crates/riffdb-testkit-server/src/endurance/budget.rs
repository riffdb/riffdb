//! The machine budget, phase deadlines, and the teardown point (ADR-0386
//! decisions 2 and 3).
//!
//! An attempt's ceiling is 148 machine-hours. The pre-measurement work has one
//! cumulative deadline from the attempt's first machine creation; every other
//! phase has its own deadline from its start. A phase that misses its
//! deadline ends the attempt as `over_budget`, and teardown starts no later
//! than the point where the machine time already used plus the time to
//! delete every live machine reaches the ceiling. All arithmetic is in
//! integer milliseconds; nothing is a float.

use serde::{Deserialize, Serialize};

/// One phase of an attempt.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Create, preflight, the history phase, the capacity probe, contract
    /// deployment, and seeding: one cumulative deadline.
    PreMeasurement,
    /// Profile A, measured.
    ProfileA,
    /// Two replicas' postflight, copy-out, and deletion.
    ReplicaRelease,
    /// Profile A close-out, profile B setup, and the hardened capacity probe.
    ProfileACloseOut,
    /// Profile B, measured.
    ProfileB,
    /// Profile B close-out and deletion.
    ProfileBCloseOut,
}

/// One phase's machines and deadline.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseBudget {
    /// The phase.
    pub phase: Phase,
    /// Machines alive during it.
    pub machines: u32,
    /// Its deadline, in minutes.
    pub minutes: u32,
}

/// ADR-0386 decision 2's table: 146.75 machine-hours.
pub const CAMPAIGN_PHASES: [PhaseBudget; 6] = [
    PhaseBudget {
        phase: Phase::PreMeasurement,
        machines: 5,
        minutes: 180,
    },
    PhaseBudget {
        phase: Phase::ProfileA,
        machines: 5,
        minutes: 24 * 60,
    },
    PhaseBudget {
        phase: Phase::ReplicaRelease,
        machines: 2,
        minutes: 15,
    },
    PhaseBudget {
        phase: Phase::ProfileACloseOut,
        machines: 3,
        minutes: 30,
    },
    PhaseBudget {
        phase: Phase::ProfileB,
        machines: 3,
        minutes: 180,
    },
    PhaseBudget {
        phase: Phase::ProfileBCloseOut,
        machines: 3,
        minutes: 15,
    },
];

/// The ceiling: 148 machine-hours, in machine-minutes.
pub const CAMPAIGN_CEILING_MINUTES: u64 = 148 * 60;

/// Milliseconds per minute.
pub const MINUTE_MS: u64 = 60_000;

/// The table's planned machine-minutes.
#[must_use]
pub fn planned_machine_minutes(phases: &[PhaseBudget]) -> u64 {
    phases
        .iter()
        .map(|p| u64::from(p.machines) * u64::from(p.minutes))
        .sum()
}

/// A phase's deadline, in Unix milliseconds: the pre-measurement deadline
/// runs from the attempt's start, every other from the phase's own start.
#[must_use]
pub fn deadline_ms(budget: &PhaseBudget, attempt_start_ms: u64, phase_start_ms: u64) -> u64 {
    let from = if budget.phase == Phase::PreMeasurement {
        attempt_start_ms
    } else {
        phase_start_ms
    };
    from.saturating_add(u64::from(budget.minutes) * MINUTE_MS)
}

/// One machine's lifetime as the provider recorded it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lifetime {
    /// Creation, Unix milliseconds.
    pub created_ms: u64,
    /// Deletion, Unix milliseconds, if recorded.
    pub deleted_ms: Option<u64>,
}

/// Machine-milliseconds used by `machines` up to `now_ms` (a live machine
/// counts until now).
#[must_use]
pub fn used_machine_ms(machines: &[Lifetime], now_ms: u64) -> u64 {
    machines
        .iter()
        .map(|m| {
            m.deleted_ms
                .unwrap_or(now_ms)
                .max(m.created_ms)
                .saturating_sub(m.created_ms)
        })
        .sum()
}

/// Whether teardown must start now: the machine time used plus the time to
/// delete every live machine reaches the ceiling.
#[must_use]
pub fn teardown_due(
    machines: &[Lifetime],
    now_ms: u64,
    deletion_ms_per_machine: u64,
    ceiling_machine_minutes: u64,
) -> bool {
    let live = machines.iter().filter(|m| m.deleted_ms.is_none()).count() as u64;
    let projected = used_machine_ms(machines, now_ms)
        .saturating_add(live.saturating_mul(deletion_ms_per_machine));
    projected >= ceiling_machine_minutes.saturating_mul(MINUTE_MS)
}
