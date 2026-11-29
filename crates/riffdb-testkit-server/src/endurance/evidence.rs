//! Facts derived from the recorded history alone: per-database operation
//! counts and time spans, the history-phase steps, final checkpoints, and
//! fault windows. The validator classifies from these, never from a
//! receipt's own summary of them.

use super::manifest::{HistoryStep, Manifest};
use super::receipt::{HistoryPhaseRecord, Measured};
use super::topology::ProfileId;
use crate::history::record::Record;
use crate::history::report::Violations;
use crate::history::stream::Merged;
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

const NS_PER_SECOND: u64 = 1_000_000_000;
/// The most distinct databases, steps, or faults one history may carry.
pub const MAX_FACTS: usize = 65_536;

/// What one database's history shows.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DatabaseFacts {
    /// Operation attempts (writes, reads, probes, lookups).
    pub operations: u64,
    /// The earliest operation's invocation.
    pub first_invoke_ns: Option<u64>,
    /// The latest operation's return.
    pub last_return_ns: Option<u64>,
    /// History-phase steps: name, start, end, in history order.
    pub steps: Vec<(String, u64, u64)>,
    /// Operations invoked at or before the last step's end.
    pub history_phase_operations: u64,
    /// The final checkpoint's declared bound, if one was recorded.
    pub final_bound_ns: Option<u64>,
}

impl DatabaseFacts {
    /// When the measured window opens: the end of the history phase, or the
    /// first operation.
    #[must_use]
    pub fn measured_start_ns(&self) -> Option<u64> {
        self.steps
            .iter()
            .map(|(_, _, ended)| *ended)
            .max()
            .or(self.first_invoke_ns)
    }

    /// Seconds from the measured window's opening to the last operation.
    #[must_use]
    pub fn measured_seconds(&self) -> u64 {
        match (self.measured_start_ns(), self.last_return_ns) {
            (Some(start), Some(end)) => end.saturating_sub(start) / NS_PER_SECOND,
            _ => 0,
        }
    }
}

/// One fault's history.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FaultFacts {
    /// Injections recorded under the identifier.
    pub injected: u32,
    /// Recoveries recorded under the identifier.
    pub recovered: u32,
}

/// Everything derived from one history.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HistoryFacts {
    /// Per database.
    pub databases: BTreeMap<String, DatabaseFacts>,
    /// Per fault identifier.
    pub faults: BTreeMap<String, FaultFacts>,
}

fn operation(record: &Record) -> Option<(&str, u64, u64)> {
    match record {
        Record::Write(r) => Some((r.database.as_str(), r.invoke_ns, r.return_ns)),
        Record::Read(r) => Some((r.database.as_str(), r.invoke_ns, r.return_ns)),
        Record::Probe(r) => Some((r.database.as_str(), r.invoke_ns, r.return_ns)),
        Record::Lookup(r) => Some((r.database.as_str(), r.invoke_ns, r.return_ns)),
        _ => None,
    }
}

impl HistoryFacts {
    /// Derives the facts of `files` in two linear passes.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be read, or the history exceeds the facts'
    /// bound.
    pub fn scan(files: &[PathBuf]) -> io::Result<Self> {
        let mut facts = Self::default();
        let mut ignored = Violations::default();
        let mut merged = Merged::open(files, &mut ignored)?;
        while let Some(located) = merged.next(&mut ignored)? {
            let record = &located.record;
            if let Some((database, invoke, ret)) = operation(record) {
                let entry = facts.database(database)?;
                entry.operations += 1;
                entry.first_invoke_ns =
                    Some(entry.first_invoke_ns.map_or(invoke, |f| f.min(invoke)));
                entry.last_return_ns = Some(entry.last_return_ns.map_or(ret, |l| l.max(ret)));
                continue;
            }
            match record {
                Record::Step(step) => {
                    let entry = facts.database(&step.database)?;
                    if entry.steps.len() >= MAX_FACTS {
                        return Err(super::invalid("the history records too many steps"));
                    }
                    entry
                        .steps
                        .push((step.step.clone(), step.started_ns, step.ended_ns));
                }
                Record::Checkpoint(c) if c.final_checkpoint => {
                    facts.database(&c.database)?.final_bound_ns = Some(c.bound_ns);
                }
                Record::Fault(f) => facts.fault(&f.id)?.injected += 1,
                Record::Recovered(r) => facts.fault(&r.id)?.recovered += 1,
                _ => {}
            }
        }
        let ends = facts
            .databases
            .iter()
            .filter_map(|(d, f)| {
                f.steps
                    .iter()
                    .map(|s| s.2)
                    .max()
                    .map(|end| (d.clone(), end))
            })
            .collect::<BTreeMap<_, _>>();
        if !ends.is_empty() {
            let mut merged = Merged::open(files, &mut ignored)?;
            while let Some(located) = merged.next(&mut ignored)? {
                if let Some((database, invoke, _)) = operation(&located.record)
                    && ends.get(database).is_some_and(|end| invoke <= *end)
                    && let Some(entry) = facts.databases.get_mut(database)
                {
                    entry.history_phase_operations += 1;
                }
            }
        }
        Ok(facts)
    }

    fn database(&mut self, database: &str) -> io::Result<&mut DatabaseFacts> {
        if !self.databases.contains_key(database) && self.databases.len() >= MAX_FACTS {
            return Err(super::invalid("the history names too many databases"));
        }
        Ok(self.databases.entry(database.to_owned()).or_default())
    }

    fn fault(&mut self, id: &str) -> io::Result<&mut FaultFacts> {
        if !self.faults.contains_key(id) && self.faults.len() >= MAX_FACTS {
            return Err(super::invalid("the history names too many faults"));
        }
        Ok(self.faults.entry(id.to_owned()).or_default())
    }

    /// Each manifest profile's measured seconds: the shortest measured
    /// window among its databases (zero for a database with no history).
    #[must_use]
    pub fn measured(&self, manifest: &Manifest) -> Vec<Measured> {
        manifest
            .profiles
            .iter()
            .map(|policy| Measured {
                profile: policy.profile,
                seconds: manifest
                    .databases
                    .iter()
                    .filter(|d| d.profile == policy.profile)
                    .map(|d| {
                        self.databases
                            .get(&d.database)
                            .map_or(0, DatabaseFacts::measured_seconds)
                    })
                    .min()
                    .unwrap_or(0),
            })
            .collect()
    }

    /// The history phase as profile A's databases record it: the steps in
    /// order of completion and the operations up to the last step's end;
    /// `None` when no step was recorded. A step name the manifest cannot
    /// name is `Err`.
    ///
    /// # Errors
    ///
    /// Returns the unknown step's name.
    pub fn history_phase(&self, manifest: &Manifest) -> Result<Option<HistoryPhaseRecord>, String> {
        let mut steps = Vec::new();
        let mut operations = 0_u64;
        for binding in manifest
            .databases
            .iter()
            .filter(|d| d.profile == ProfileId::A)
        {
            if let Some(facts) = self.databases.get(&binding.database) {
                steps.extend(facts.steps.iter().cloned());
                operations += facts.history_phase_operations;
            }
        }
        if steps.is_empty() {
            return Ok(None);
        }
        steps.sort_by_key(|(_, started, ended)| (*ended, *started));
        let mut parsed = Vec::new();
        for (name, _, _) in steps {
            let step: HistoryStep = serde_json::from_value(serde_json::Value::String(name.clone()))
                .map_err(|_| name.clone())?;
            parsed.push(step);
        }
        Ok(Some(HistoryPhaseRecord {
            operations,
            steps: parsed,
        }))
    }
}
