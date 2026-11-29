//! Per-machine host validity (ADR-0146 decision 2, applied per machine by
//! ADR-0386 decision 1).
//!
//! The preflight records bounded cumulative CPU and steal ticks from the
//! aggregate `/proc/stat` row, the logical CPU count, and a digest of the
//! boot identity; the postflight records the same. A machine is host-invalid
//! when its postflight is absent, its boot or CPU count changed, a counter
//! regressed, no CPU time elapsed, steal exceeds 1.00 percent of elapsed
//! ticks, or an interfering process was inventoried. Nothing here is a
//! process argument, address, or raw `/proc` text.

use super::{Finding, FindingCode, is_identifier, is_sha256_hex, sha256_hex};
use serde::{Deserialize, Serialize};
use std::io;

/// The fixed steal ceiling: 1.00 percent, in basis points.
pub const STEAL_CEILING_BASIS_POINTS: u64 = 100;

/// One boundary's counters.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CpuCounters {
    /// SHA-256 of the kernel's boot identity.
    pub boot_sha256: String,
    /// Logical CPUs.
    pub logical_cpus: u32,
    /// Cumulative ticks of every state, aggregate row.
    pub total_ticks: u64,
    /// Cumulative steal ticks, aggregate row.
    pub steal_ticks: u64,
}

/// One machine's host validity.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostValidity {
    /// The topology's machine identifier.
    pub machine: String,
    /// The preflight.
    pub preflight: CpuCounters,
    /// The postflight; absent if the machine was never observed again.
    pub postflight: Option<CpuCounters>,
    /// Interfering processes the bounded inventory found.
    pub interfering_processes: u32,
}

impl HostValidity {
    /// Why this machine is host-invalid, if it is.
    #[must_use]
    pub fn finding(&self) -> Option<Finding> {
        let invalid = |detail: &str| {
            Some(Finding::new(
                FindingCode::HostInvalid,
                format!("machine {:.64}: {detail}", self.machine),
            ))
        };
        if !is_identifier(&self.machine) || !is_sha256_hex(&self.preflight.boot_sha256) {
            return invalid("the host-validity record is malformed");
        }
        let Some(post) = &self.postflight else {
            return invalid("no postflight was recorded");
        };
        let pre = &self.preflight;
        if post.boot_sha256 != pre.boot_sha256 {
            return invalid("the machine rebooted");
        }
        if post.logical_cpus != pre.logical_cpus {
            return invalid("the logical CPU count changed");
        }
        if post.total_ticks < pre.total_ticks || post.steal_ticks < pre.steal_ticks {
            return invalid("a counter regressed");
        }
        let total = post.total_ticks - pre.total_ticks;
        let steal = post.steal_ticks - pre.steal_ticks;
        if total == 0 {
            return invalid("no CPU time elapsed");
        }
        if u128::from(steal) * 10_000 > u128::from(total) * u128::from(STEAL_CEILING_BASIS_POINTS) {
            return invalid("steal exceeds 1.00 percent of elapsed ticks");
        }
        if self.interfering_processes > 0 {
            return invalid("an interfering process was inventoried");
        }
        None
    }
}

/// Parses the aggregate `cpu` row of `/proc/stat` text: (total, steal).
#[must_use]
pub fn parse_proc_stat(text: &str) -> Option<(u64, u64)> {
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let values = line
        .split_whitespace()
        .skip(1)
        .take(10)
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    if values.len() < 8 {
        return None;
    }
    let total = values
        .iter()
        .try_fold(0_u64, |sum, v| sum.checked_add(*v))?;
    Some((total, values[7]))
}

/// The local machine's counters, from `/proc`.
///
/// # Errors
///
/// Fails if `/proc` cannot be read or parsed.
pub fn observe_local() -> io::Result<CpuCounters> {
    let stat = std::fs::read_to_string("/proc/stat")?;
    let (total_ticks, steal_ticks) =
        parse_proc_stat(&stat).ok_or_else(|| super::invalid("unparseable /proc/stat"))?;
    let boot = std::fs::read("/proc/sys/kernel/random/boot_id")?;
    let logical_cpus = u32::try_from(
        stat.lines()
            .filter(|l| l.starts_with("cpu") && l.as_bytes().get(3).is_some_and(u8::is_ascii_digit))
            .count(),
    )
    .unwrap_or(u32::MAX);
    Ok(CpuCounters {
        boot_sha256: sha256_hex(&boot),
        logical_cpus,
        total_ticks,
        steal_ticks,
    })
}
