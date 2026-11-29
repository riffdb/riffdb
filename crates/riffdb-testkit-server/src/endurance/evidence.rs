//! Facts derived from the recorded history alone: per-database operation
//! counts, time spans, gaps, and hourly density, the history-phase steps,
//! final checkpoints, fault times, and each file's clock anchor. The
//! validator classifies from these, never from a receipt's own summary of
//! them.

use super::manifest::{HistoryStep, Manifest};
use super::receipt::{HistoryPhaseRecord, Measured};
use super::topology::ProfileId;
use crate::history::record::{ClockAnchor, Record};
use crate::history::report::Violations;
use crate::history::stream::Merged;
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

const NS_PER_SECOND: u64 = 1_000_000_000;
const NS_PER_HOUR: u64 = 3_600 * NS_PER_SECOND;
/// The most distinct databases, steps, faults, long gaps, or measured hours
/// one history may carry.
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
    /// The `ok` commands' (writes') liveness.
    pub commands: Density,
    /// The `ok` reads' liveness.
    pub reads: Density,
}

/// Which operations a [`Density`] counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationClass {
    /// Writes that returned `ok`.
    Command,
    /// Reads that returned `ok`.
    Read,
}

/// How steadily one class of `ok` operations ran: a failed, unknown, or
/// retried attempt is not progress, and a workload whose writes hang while
/// its reads keep polling shows its writes' gap.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Density {
    /// The latest `ok` return of the class so far.
    pub last_return_ns: Option<u64>,
    /// Every interval longer than the profile's gap bound with no `ok`
    /// operation of the class returning, `(from, to)`: between consecutive
    /// returns, from the database's first invocation to the first return,
    /// and from the last return to the database's last return (the whole
    /// span when the class never returned `ok`).
    pub long_gaps: Vec<(u64, u64)>,
    /// `ok` operations of the class invoked inside the measured window.
    pub measured: u64,
    /// `ok` operations of the class invoked in each full measured hour.
    pub hourly: Vec<u64>,
}

impl Density {
    fn gap(&mut self, from: u64, to: u64, bound: u64, overflowed: &mut bool) {
        if to.saturating_sub(from) > bound {
            if self.long_gaps.len() < MAX_FACTS {
                self.long_gaps.push((from, to));
            } else {
                *overflowed = true;
            }
        }
    }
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
        self.measured_ns() / NS_PER_SECOND
    }

    fn measured_ns(&self) -> u64 {
        match (self.measured_start_ns(), self.last_return_ns) {
            (Some(start), Some(end)) => end.saturating_sub(start),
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
    /// The first injection's time.
    pub injected_ns: Option<u64>,
    /// The first recovery's time.
    pub recovered_ns: Option<u64>,
}

impl FaultFacts {
    /// The window this fault excuses, extended by `grace_ns`: from its
    /// injection to its recovery, or only its injection when it never
    /// recovered.
    #[must_use]
    pub fn window(&self, grace_ns: u64) -> Option<(u64, u64)> {
        let injected = self.injected_ns?;
        let end = self.recovered_ns.unwrap_or(injected).max(injected);
        Some((injected, end.saturating_add(grace_ns)))
    }
}

/// Everything derived from one history.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HistoryFacts {
    /// Per database.
    pub databases: BTreeMap<String, DatabaseFacts>,
    /// Per fault identifier.
    pub faults: BTreeMap<String, FaultFacts>,
    /// Each history file's clock anchor, in file order.
    pub anchors: Vec<ClockAnchor>,
    /// Whether more long gaps were found than the facts hold.
    pub gaps_overflowed: bool,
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

/// The density class of an `ok` write or read; `None` for anything else.
fn ok_class(record: &Record) -> Option<OperationClass> {
    use crate::history::record::ResultClass;
    match record {
        Record::Write(w) if w.result == ResultClass::Ok => Some(OperationClass::Command),
        Record::Read(r) if r.result == ResultClass::Ok => Some(OperationClass::Read),
        _ => None,
    }
}

impl DatabaseFacts {
    /// The density of `class`.
    #[must_use]
    pub const fn density(&self, class: OperationClass) -> &Density {
        match class {
            OperationClass::Command => &self.commands,
            OperationClass::Read => &self.reads,
        }
    }

    const fn density_mut(&mut self, class: OperationClass) -> &mut Density {
        match class {
            OperationClass::Command => &mut self.commands,
            OperationClass::Read => &mut self.reads,
        }
    }
}

impl HistoryFacts {
    /// Derives the facts of `files` in two linear passes, measuring gaps
    /// against each database's profile bound in `manifest`.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be read, or the history exceeds the facts'
    /// bound.
    pub fn scan(files: &[PathBuf], manifest: &Manifest) -> io::Result<Self> {
        let gap_bound = manifest
            .databases
            .iter()
            .filter_map(|d| {
                manifest.profile(d.profile).map(|p| {
                    (
                        d.database.as_str(),
                        u64::from(p.max_operation_gap_seconds) * NS_PER_SECOND,
                    )
                })
            })
            .collect::<BTreeMap<_, _>>();
        let mut facts = Self::default();
        let mut ignored = Violations::default();
        let mut merged = Merged::open(files, &mut ignored)?;
        facts.anchors = merged.anchors().into_iter().map(|(_, a)| a).collect();
        while let Some(located) = merged.next(&mut ignored)? {
            let record = &located.record;
            if let Some((database, invoke, ret)) = operation(record) {
                let bound = gap_bound.get(database).copied();
                let class = ok_class(record);
                let mut overflowed = false;
                let entry = facts.database(database)?;
                entry.operations += 1;
                let first = *entry.first_invoke_ns.get_or_insert(invoke);
                entry.first_invoke_ns = Some(first.min(invoke));
                entry.last_return_ns = Some(entry.last_return_ns.map_or(ret, |l| l.max(ret)));
                if let (Some(class), Some(bound)) = (class, bound) {
                    let density = entry.density_mut(class);
                    let from = density.last_return_ns.unwrap_or(first);
                    density.gap(from, ret, bound, &mut overflowed);
                    density.last_return_ns =
                        Some(density.last_return_ns.map_or(ret, |l| l.max(ret)));
                }
                facts.gaps_overflowed |= overflowed;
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
                Record::Fault(f) => {
                    let fault = facts.fault(&f.id)?;
                    fault.injected += 1;
                    fault.injected_ns.get_or_insert(f.injected_ns);
                }
                Record::Recovered(r) => {
                    let fault = facts.fault(&r.id)?;
                    fault.recovered += 1;
                    fault.recovered_ns.get_or_insert(r.recovered_ns);
                }
                _ => {}
            }
        }
        // Each class's trailing gap runs to the database's last return.
        for (database, entry) in &mut facts.databases {
            let (Some(bound), Some(last)) =
                (gap_bound.get(database.as_str()), entry.last_return_ns)
            else {
                continue;
            };
            let first = entry.first_invoke_ns.unwrap_or(last);
            for class in [OperationClass::Command, OperationClass::Read] {
                let density = entry.density_mut(class);
                let from = density.last_return_ns.unwrap_or(first);
                let mut overflowed = false;
                density.gap(from, last, *bound, &mut overflowed);
                facts.gaps_overflowed |= overflowed;
            }
        }
        // The second pass places each operation against its database's
        // history phase and measured window.
        let windows = facts
            .databases
            .iter()
            .map(|(d, f)| {
                let steps_end = f.steps.iter().map(|s| s.2).max();
                let start = f.measured_start_ns().unwrap_or(0);
                let hours = usize::try_from(f.measured_ns() / NS_PER_HOUR)
                    .unwrap_or(usize::MAX)
                    .min(MAX_FACTS);
                (d.clone(), (steps_end, start, hours))
            })
            .collect::<BTreeMap<_, _>>();
        for (database, (_, _, hours)) in &windows {
            if let Some(entry) = facts.databases.get_mut(database) {
                entry.commands.hourly = vec![0; *hours];
                entry.reads.hourly = vec![0; *hours];
            }
        }
        let mut merged = Merged::open(files, &mut ignored)?;
        while let Some(located) = merged.next(&mut ignored)? {
            let Some((database, invoke, _)) = operation(&located.record) else {
                continue;
            };
            let class = ok_class(&located.record);
            let (Some(&(steps_end, start, _)), Some(entry)) =
                (windows.get(database), facts.databases.get_mut(database))
            else {
                continue;
            };
            if steps_end.is_some_and(|end| invoke <= end) {
                entry.history_phase_operations += 1;
            }
            if invoke >= start
                && let Some(class) = class
            {
                let density = entry.density_mut(class);
                density.measured += 1;
                let hour = usize::try_from((invoke - start) / NS_PER_HOUR).unwrap_or(usize::MAX);
                if let Some(count) = density.hourly.get_mut(hour) {
                    *count += 1;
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

    /// The longest stretch of `database`'s history with no `ok` operation
    /// of `class` returning and no fault window (extended by `grace_ns`)
    /// open, in nanoseconds.
    #[must_use]
    pub fn longest_unexcused_gap_ns(
        &self,
        database: &str,
        class: OperationClass,
        grace_ns: u64,
    ) -> u64 {
        let Some(facts) = self.databases.get(database).map(|d| d.density(class)) else {
            return 0;
        };
        let mut windows = self
            .faults
            .values()
            .filter_map(|f| f.window(grace_ns))
            .collect::<Vec<_>>();
        windows.sort_unstable();
        let mut longest = 0;
        for &(from, to) in &facts.long_gaps {
            // Walk the gap, skipping every window that overlaps it.
            let mut cursor = from;
            for &(open, close) in &windows {
                if close < cursor || open > to {
                    continue;
                }
                if open > cursor {
                    longest = longest.max(open - cursor);
                }
                cursor = cursor.max(close);
                if cursor >= to {
                    break;
                }
            }
            if cursor < to {
                longest = longest.max(to - cursor);
            }
        }
        longest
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
