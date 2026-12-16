//! The frozen scenario catalog (ADR-0385 decision 9).
//!
//! Each scenario has an identifier, a family, the profile and schedule timing
//! it runs in, its prerequisite packages, and its witness: the recorded
//! observation that proves the fault reached its path. A catalog ID absent
//! from the run, run without its witness, or skipped because a prerequisite
//! is not closed in `work_packages.yaml` at the receipt's source revision
//! makes the receipt `partial`. The 57-scenario campaign catalog is WP-974's;
//! this module owns the schema and its checks.

use super::disclosure;
use super::topology::ProfileId;
use super::{CATALOG_SCHEMA, Finding, FindingCode, MAX_TEXT};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// The most scenarios a catalog may hold.
pub const MAX_SCENARIOS: usize = 128;
/// The most prerequisites one scenario may name.
pub const MAX_PREREQUISITES: usize = 24;

/// A scenario family; a closed set.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    /// The history phase.
    History,
    /// Retention.
    Retention,
    /// Contract migration.
    ContractMigration,
    /// Promotion, switchover, retirement.
    Promotion,
    /// Sagas.
    Saga,
    /// Clients and consumers.
    Client,
    /// Hosted MCP.
    HostedMcp,
    /// Backup and restore.
    Backup,
    /// Certificates.
    Certificate,
    /// Network, disk, clock.
    Network,
    /// Process kills.
    Process,
}

/// One scenario.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    /// Its identifier (`N3`).
    pub id: String,
    /// Its family.
    pub family: Family,
    /// The profile it runs in.
    pub profile: ProfileId,
    /// When it runs in the schedule, as the design page states it.
    pub timing: String,
    /// The packages that must be closed before it can pass.
    pub prerequisites: Vec<String>,
    /// The observation proving the fault reached its path.
    pub witness: String,
    /// Whether it runs once rather than in every lap.
    pub once_only: bool,
}

/// The catalog.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    /// [`CATALOG_SCHEMA`].
    pub schema: String,
    /// Every scenario.
    pub scenarios: Vec<Scenario>,
}

fn is_scenario_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    (2..=3).contains(&bytes.len())
        && bytes[0].is_ascii_uppercase()
        && bytes[1..].iter().all(u8::is_ascii_digit)
}

/// Whether `id` names a work package (`WP-971`).
#[must_use]
pub fn is_package_id(id: &str) -> bool {
    id.strip_prefix("WP-")
        .is_some_and(|n| (3..=4).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit()))
}

impl Catalog {
    /// The scenario `id`.
    #[must_use]
    pub fn scenario(&self, id: &str) -> Option<&Scenario> {
        self.scenarios.iter().find(|s| s.id == id)
    }

    /// Structural findings: schema, bounds, identifiers, prerequisites, and
    /// redaction.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        if self.schema != CATALOG_SCHEMA {
            out.push(Finding::new(
                FindingCode::Malformed,
                "catalog schema is not the v1 catalog schema",
            ));
        }
        if self.scenarios.is_empty() || self.scenarios.len() > MAX_SCENARIOS {
            out.push(Finding::new(
                FindingCode::Malformed,
                format!("the catalog holds {} scenarios", self.scenarios.len()),
            ));
        }
        let mut ids = BTreeSet::new();
        for scenario in &self.scenarios {
            if !is_scenario_id(&scenario.id) || !ids.insert(scenario.id.as_str()) {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    format!(
                        "scenario identifier {:.8} is malformed or repeated",
                        scenario.id
                    ),
                ));
            }
            if scenario.timing.is_empty()
                || scenario.timing.len() > MAX_TEXT
                || scenario.witness.is_empty()
                || scenario.witness.len() > MAX_TEXT
            {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    format!(
                        "scenario {:.8} has an empty or oversized timing or witness",
                        scenario.id
                    ),
                ));
            }
            if scenario.prerequisites.len() > MAX_PREREQUISITES
                || scenario.prerequisites.iter().any(|p| !is_package_id(p))
            {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    format!(
                        "scenario {:.8} names a prerequisite that is not a registered package identifier",
                        scenario.id
                    ),
                ));
            }
        }
        if let Ok(value) = serde_json::to_value(self) {
            out.extend(disclosure::scan(&value));
        }
        out
    }
    /// Structural findings against `work_packages.yaml`: every prerequisite
    /// must name a registered work package (ADR-0385 decision 9).
    #[must_use]
    pub fn registered_prerequisite_findings(&self, work_packages: &str) -> Vec<Finding> {
        let registered = registered_packages(work_packages);
        let mut out = Vec::new();
        for scenario in &self.scenarios {
            for prerequisite in &scenario.prerequisites {
                if !registered.contains(prerequisite) {
                    out.push(Finding::new(
                        FindingCode::Malformed,
                        format!(
                            "scenario {:.8} names prerequisite {:.16} that is not registered",
                            scenario.id, prerequisite
                        ),
                    ));
                }
            }
        }
        out
    }
}

/// Every package identifier registered in a `work_packages.yaml` text.
#[must_use]
pub fn registered_packages(work_packages: &str) -> BTreeSet<String> {
    let mut registered = BTreeSet::new();
    for line in work_packages.lines() {
        if let Some(id) = line.strip_prefix("- id: ") {
            let id = id.trim();
            if is_package_id(id) {
                registered.insert(id.to_owned());
            }
        }
    }
    registered
}

/// The packages whose closure or top-level status records `complete` or `done`
/// in a `work_packages.yaml` text.
#[must_use]
pub fn closed_packages(work_packages: &str) -> BTreeSet<String> {
    let mut closed = BTreeSet::new();
    let mut current: Option<&str> = None;
    let mut in_closure = false;
    for line in work_packages.lines() {
        if let Some(id) = line.strip_prefix("- id: ") {
            current = Some(id.trim());
            in_closure = false;
            continue;
        }
        if line.starts_with("  ") && !line.starts_with("   ") {
            let trimmed = line.trim_end();
            if matches!(trimmed, "  status: complete" | "  status: done")
                && let Some(id) = current
                && is_package_id(id)
            {
                closed.insert(id.to_owned());
            }
            in_closure = trimmed == "  closure:";
            continue;
        }
        if in_closure
            && matches!(line.trim_end(), "    status: complete" | "    status: done")
            && let Some(id) = current
            && is_package_id(id)
        {
            closed.insert(id.to_owned());
        }
    }
    closed
}
