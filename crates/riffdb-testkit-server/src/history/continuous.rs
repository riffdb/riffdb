//! The continuous check: items 1 to 6, 8, and 14 of the oracle over a
//! sliding window, so a violation stops the run within minutes.
//!
//! Records are fed in order time. Per key it keeps only the positions,
//! elements, and real-time floor seen inside the window; per idempotency key
//! and consumer effect only what the window holds. Memory is bounded by the
//! window's keys and open operations, never by history length. Anything the
//! window cannot decide is left to the complete check.

use super::global::{Global, RealTimeFloor};
use super::meta::{Config, Meta};
use super::record::{ReadPolicy, Record, ResultClass};
use super::report::{OpRef, Report, Violation, ViolationClass as V, Violations, excerpt};
use super::stream::{Located, Merged};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

/// The most positions one key keeps inside the window.
const MAX_KEY_POSITIONS: usize = 4096;

#[derive(Default)]
struct KeyWindow {
    positions: BTreeMap<u64, (String, OpRef)>,
    floor: RealTimeFloor,
    touched_ns: u64,
}

#[derive(Clone)]
struct ElementState {
    key: String,
    position: Option<u64>,
    ok: bool,
    unknown: bool,
    failed_at: Option<OpRef>,
    seen_ns: u64,
}

struct Stored {
    input: String,
    sequence: Option<u64>,
    outcome: Option<String>,
    at: OpRef,
    seen_ns: u64,
}

/// The sliding-window checker; feed it records in order time.
pub struct ContinuousChecker {
    config: Config,
    meta: Meta,
    global: Global,
    keys: HashMap<(String, String), KeyWindow>,
    elements: HashMap<(String, String), ElementState>,
    stored: HashMap<(String, String), Stored>,
    effects: HashMap<(String, String, String), (OpRef, u64)>,
    expiry: VecDeque<(u64, Expiring)>,
    now_ns: u64,
    violations: Violations,
}

enum Expiring {
    Key(String, String),
    Element(String, String),
    Stored(String, String),
    Effect(String, String, String),
}

impl ContinuousChecker {
    /// A checker that learns fault windows, migrations, and fences from the
    /// records themselves, as a live run writes them.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            meta: Meta::default(),
            global: Global::new(config.clone()),
            config,
            keys: HashMap::new(),
            elements: HashMap::new(),
            stored: HashMap::new(),
            effects: HashMap::new(),
            expiry: VecDeque::new(),
            now_ns: 0,
            violations: Violations::default(),
        }
    }

    /// Checks one record; returns how many violations it raised.
    pub fn feed(&mut self, located: &Located) -> usize {
        let before: u64 = self.violations.counts().values().sum();
        let mut v = std::mem::take(&mut self.violations);
        self.now_ns = self.now_ns.max(located.order_ns);
        self.meta.absorb(&located.record, located.at, &mut v);
        self.global.observe(&self.meta, located, &mut v);
        let at = located.at;
        match &located.record {
            Record::Write(w) => {
                let element_key = (w.database.clone(), w.element.clone());
                let state =
                    self.elements
                        .entry(element_key.clone())
                        .or_insert_with(|| ElementState {
                            key: w.key.clone(),
                            position: None,
                            ok: false,
                            unknown: false,
                            failed_at: None,
                            seen_ns: w.return_ns,
                        });
                state.seen_ns = w.return_ns;
                match w.result {
                    ResultClass::Ok => {
                        state.ok = true;
                        state.position = state.position.or(w.position);
                    }
                    ResultClass::Unknown => state.unknown = true,
                    ResultClass::Failed => {
                        state.failed_at.get_or_insert(at);
                    }
                }
                self.expiry
                    .push_back((w.return_ns, Expiring::Element(element_key.0, element_key.1)));
                self.idempotency(w, at, &mut v);
                if w.result == ResultClass::Ok
                    && let Some(position) = w.position
                {
                    let window_ns = self.config.window_ns;
                    let window = self.key(&w.database, &w.key, w.return_ns);
                    // A replay took effect at an earlier attempt, whose
                    // invoke the window may no longer hold.
                    if !w.replayed
                        && let Some((h, h_at)) = window.floor.before(w.invoke_ns)
                        && position <= h
                    {
                        v.push(Violation::new(
                            V::FutureRead,
                            format!(
                                "{}: append at {position} began after length {h} was \
                                     observed",
                                w.key
                            ),
                            &[h_at, at],
                        ));
                    }
                    window
                        .floor
                        .contribute(w.return_ns, position, at, window_ns);
                    Self::place(window, &w.key, position, &w.element, at, &mut v);
                }
            }
            Record::Read(r) if r.result == ResultClass::Ok => {
                let length = r.length.unwrap_or(0);
                for entry in &r.tail {
                    if let Some(state) = self
                        .elements
                        .get(&(r.database.clone(), entry.element.clone()))
                    {
                        if let Some(failed) = state.failed_at
                            && !state.ok
                            && !state.unknown
                        {
                            v.push(Violation::new(
                                V::FailedWriteVisible,
                                format!(
                                    "failed append {} to {} was read",
                                    entry.element, state.key
                                ),
                                &[failed, at],
                            ));
                        }
                        if state.key != r.key {
                            v.push(Violation::new(
                                V::NonPrefixRead,
                                format!(
                                    "element {} of {} was read in {}",
                                    entry.element, state.key, r.key
                                ),
                                &[at],
                            ));
                        }
                    }
                }
                let window_ns = self.config.window_ns;
                let window = self.key(&r.database, &r.key, r.return_ns);
                if r.policy == ReadPolicy::Primary {
                    if let Some((h, h_at)) = window.floor.before(r.invoke_ns)
                        && length < h
                    {
                        v.push(Violation::new(
                            V::StaleRead,
                            format!(
                                "{}: a linearizable read of length {length} began after \
                                 length {h}",
                                r.key
                            ),
                            &[h_at, at],
                        ));
                    }
                    window.floor.contribute(r.return_ns, length, at, window_ns);
                }
                for entry in &r.tail {
                    Self::place(window, &r.key, entry.position, &entry.element, at, &mut v);
                }
            }
            Record::Promotion(p) => {
                // Profile B's accepted loss may rewrite positions after the
                // follower frontier; the complete check owns that range.
                self.keys.retain(|(database, _), _| *database != p.database);
            }
            Record::Effect(e) => {
                let key = (e.database.clone(), e.consumer.clone(), e.event_id.clone());
                if let Some((first, _)) = self.effects.get(&key) {
                    v.push(Violation::new(
                        V::ConsumerEffectNotConserved,
                        format!("consumer {} applied event {} twice", e.consumer, e.event_id),
                        &[*first, at],
                    ));
                } else {
                    self.effects.insert(key.clone(), (at, e.at_ns));
                    self.expiry
                        .push_back((e.at_ns, Expiring::Effect(key.0, key.1, key.2)));
                }
            }
            _ => {}
        }
        self.expire();
        self.violations = v;
        let after: u64 = self.violations.counts().values().sum();
        usize::try_from(after - before).unwrap_or(usize::MAX)
    }

    fn key(&mut self, database: &str, key: &str, at_ns: u64) -> &mut KeyWindow {
        let id = (database.to_owned(), key.to_owned());
        if !self.keys.contains_key(&id) {
            self.expiry
                .push_back((at_ns, Expiring::Key(id.0.clone(), id.1.clone())));
        }
        let window = self.keys.entry(id).or_default();
        window.touched_ns = window.touched_ns.max(at_ns);
        window
    }

    fn place(
        window: &mut KeyWindow,
        key: &str,
        position: u64,
        element: &str,
        at: OpRef,
        v: &mut Violations,
    ) {
        match window.positions.get(&position) {
            Some((known, known_at)) if known != element => v.push(Violation::new(
                V::NonPrefixRead,
                format!("{key}: position {position} holds {known} and {element}"),
                &[*known_at, at],
            )),
            Some(_) => {}
            None => {
                if let Some((&other, _)) = window
                    .positions
                    .iter()
                    .find(|(_, (known, _))| known == element)
                {
                    v.push(Violation::new(
                        V::NonPrefixRead,
                        format!("{key}: {element} at {position} and at {other}"),
                        &[at],
                    ));
                }
                window.positions.insert(position, (element.to_owned(), at));
                while window.positions.len() > MAX_KEY_POSITIONS {
                    window.positions.pop_first();
                }
            }
        }
    }

    fn idempotency(&mut self, w: &super::record::Write, at: OpRef, v: &mut Violations) {
        let id = (w.database.clone(), w.idempotency_key.clone());
        match self.stored.get_mut(&id) {
            None => {
                self.stored.insert(
                    id.clone(),
                    Stored {
                        input: w.input_digest.clone(),
                        sequence: w.commit_sequence,
                        outcome: w.outcome_digest.clone(),
                        at,
                        seen_ns: w.return_ns,
                    },
                );
                self.expiry
                    .push_back((w.return_ns, Expiring::Stored(id.0, id.1)));
            }
            Some(stored) => {
                stored.seen_ns = w.return_ns;
                if stored.input != w.input_digest {
                    if w.result == ResultClass::Ok {
                        v.push(Violation::new(
                            V::IdempotencyInputNotRefused,
                            format!(
                                "idempotency key {} accepted a different input",
                                w.idempotency_key
                            ),
                            &[stored.at, at],
                        ));
                    }
                    return;
                }
                if w.result != ResultClass::Ok {
                    return;
                }
                match stored.sequence {
                    None => {
                        stored.sequence = w.commit_sequence;
                        stored.outcome = w.outcome_digest.clone();
                        stored.at = at;
                    }
                    Some(sequence) if Some(sequence) != w.commit_sequence => {
                        v.push(Violation::new(
                            V::DuplicateEffect,
                            format!(
                                "idempotency key {} committed at {sequence} and again",
                                w.idempotency_key
                            ),
                            &[stored.at, at],
                        ));
                    }
                    Some(_) if stored.outcome != w.outcome_digest => {
                        v.push(Violation::new(
                            V::IdempotencyOutcomeDiverged,
                            format!(
                                "idempotency key {} returned two outcomes",
                                w.idempotency_key
                            ),
                            &[stored.at, at],
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
    }

    fn expire(&mut self) {
        let horizon = self.now_ns.saturating_sub(self.config.window_ns);
        while let Some((seen, _)) = self.expiry.front() {
            if *seen >= horizon {
                break;
            }
            let Some((_, item)) = self.expiry.pop_front() else {
                break;
            };
            match item {
                Expiring::Key(d, k) => {
                    // A key's window is dropped once it saw nothing for a
                    // whole window; an active key is re-queued.
                    let id = (d, k);
                    match self.keys.get(&id).map(|w| w.touched_ns) {
                        Some(touched) if touched >= horizon => {
                            self.expiry.push_back((touched, Expiring::Key(id.0, id.1)));
                        }
                        _ => {
                            self.keys.remove(&id);
                        }
                    }
                }
                Expiring::Element(d, e) => {
                    let id = (d, e);
                    if self.elements.get(&id).is_some_and(|s| s.seen_ns < horizon) {
                        self.elements.remove(&id);
                    }
                }
                Expiring::Stored(d, k) => {
                    let id = (d, k);
                    if self.stored.get(&id).is_some_and(|s| s.seen_ns < horizon) {
                        self.stored.remove(&id);
                    }
                }
                Expiring::Effect(d, c, e) => {
                    self.effects.remove(&(d, c, e));
                }
            }
        }
    }

    /// Ends the check and reports.
    ///
    /// # Errors
    ///
    /// Fails only if a quoted history file cannot be read.
    pub fn finish(mut self, files: &[PathBuf]) -> io::Result<Report> {
        let (totals, windows) = self.global.finish(&self.meta, &mut self.violations);
        let counterexample = excerpt(files, self.violations.listed())?;
        Ok(Report {
            mode: "continuous",
            checker: super::complete::CHECKER,
            totals,
            counts: self.violations.counts().clone(),
            violations: self.violations.listed().to_vec(),
            counterexample,
            windows,
        })
    }
}

/// Runs the continuous check over recorded files as a live run would see
/// them, in order time.
///
/// # Errors
///
/// Fails only if a file cannot be read.
pub fn check_continuous(files: &[PathBuf], _scratch: &Path, config: &Config) -> io::Result<Report> {
    let mut checker = ContinuousChecker::new(config.clone());
    let mut merged = Merged::open(files, &mut checker.violations)?;
    loop {
        let mut v = std::mem::take(&mut checker.violations);
        let next = merged.next(&mut v)?;
        checker.violations = v;
        let Some(located) = next else { break };
        checker.feed(&located);
    }
    checker.finish(files)
}
