//! The continuous check: items 1 to 6, 8, and 14 of the oracle over a
//! sliding window, so a violation stops the run within minutes.
//!
//! Records are fed in order time. Per key it keeps only the positions,
//! acknowledged commit sequences, and real-time floor seen inside the
//! window; per idempotency key and consumer effect only what the window
//! holds. Memory is bounded by the window's keys and open operations, never
//! by history length. A checkpoint log shorter than a position the window
//! saw is a lost acknowledged or vanished unknown write. An accepted profile
//! B promotion forgets only what its range may have lost: each key's
//! positions after the last acknowledged write, or the longest read, at or
//! below the follower frontier; what survives floors the new lineage's
//! linearizable reads. Anything the window cannot decide is left to the
//! complete check.

use super::global::{Global, RealTimeFloor};
use super::meta::{Config, Meta};
use super::record::{LogChunk, Lookup, Profile, Read, ReadPolicy, Record, ResultClass, Write};
use super::report::{OpRef, Report, Violation, ViolationClass as V, Violations, excerpt};
use super::stream::{Located, Merged};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

/// The most positions or commit sequences one key keeps inside the window.
const MAX_KEY_POSITIONS: usize = 4096;

#[derive(Default)]
struct KeyWindow {
    positions: BTreeMap<u64, (String, OpRef)>,
    /// Acknowledged appends of the current lineage: sequence to position.
    writes: BTreeMap<u64, (u64, OpRef)>,
    /// Read lengths by snapshot, kept as a staircase: each entry's length
    /// exceeds every entry at a lower snapshot.
    observed: BTreeMap<u64, (u64, OpRef)>,
    floor: RealTimeFloor,
    touched_ns: u64,
}

impl KeyWindow {
    /// The highest position acknowledged at or below `sequence`.
    fn covered(&self, sequence: u64) -> Option<(u64, OpRef)> {
        self.writes
            .range(..=sequence)
            .map(|(_, &(position, at))| (position, at))
            .max_by_key(|&(position, _)| position)
    }

    /// Notes a read of `length` at `snapshot` of the current lineage.
    fn observe(&mut self, snapshot: u64, length: u64, at: OpRef) {
        if self
            .observed
            .range(..=snapshot)
            .next_back()
            .is_some_and(|(_, &(known, _))| known >= length)
        {
            return;
        }
        self.observed
            .retain(|&s, &mut (known, _)| s < snapshot || known > length);
        self.observed.insert(snapshot, (length, at));
        if self.observed.len() > MAX_KEY_POSITIONS {
            // Forgetting the lowest only weakens what a promotion carries.
            self.observed.pop_first();
        }
    }

    /// The longest prefix known to survive a fence at `frontier`: the last
    /// acknowledged write, or the longest read, at or below it.
    fn surviving(&self, frontier: u64) -> Option<(u64, OpRef)> {
        let read = self
            .observed
            .range(..=frontier)
            .next_back()
            .map(|(_, &observed)| observed);
        match (self.covered(frontier), read) {
            (Some(write), Some(read)) => Some(if read.0 > write.0 { read } else { write }),
            (write, read) => write.or(read),
        }
    }
}

#[derive(Clone)]
struct ElementState {
    key: String,
    ok: Option<(u64, u64)>,
    unknown: bool,
    failed_at: Option<OpRef>,
    seen_ns: u64,
}

struct Stored {
    input: String,
    sequence: Option<(u64, u64)>,
    outcome: Option<String>,
    unknown: bool,
    /// Whether an attempt may have stored the outcome a replay returns.
    stored: bool,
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
    first_ns: Option<u64>,
    now_ns: u64,
    /// False once the metadata bound is exceeded: the history is malformed
    /// and nothing more is checked.
    open: bool,
    violations: Violations,
}

enum Expiring {
    Key(String, String),
    Element(String, String),
    Stored(String, String),
    Effect(String, String, String),
}

impl ContinuousChecker {
    /// A checker that learns fault windows, profiles, migrations, fences, and
    /// promotions from the records themselves, as a live run writes them.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            meta: Meta::new(&config),
            global: Global::new(config.clone()),
            config,
            keys: HashMap::new(),
            elements: HashMap::new(),
            stored: HashMap::new(),
            effects: HashMap::new(),
            expiry: VecDeque::new(),
            first_ns: None,
            now_ns: 0,
            open: true,
            violations: Violations::default(),
        }
    }

    /// Checks one record; returns how many violations it raised.
    pub fn feed(&mut self, located: &Located) -> usize {
        if !self.open {
            return 0;
        }
        let before: u64 = self.violations.counts().values().sum();
        let mut v = std::mem::take(&mut self.violations);
        self.now_ns = self.now_ns.max(located.order_ns);
        if located.record.order_ns().is_some() {
            self.first_ns.get_or_insert(located.order_ns);
        }
        self.open = self.meta.absorb(&located.record, located.at, &mut v);
        if self.open {
            self.global.observe(&self.meta, located, &mut v);
            let at = located.at;
            match &located.record {
                Record::Write(w) => self.write(w, at, &mut v),
                Record::Read(r) if r.result == ResultClass::Ok => self.read(r, at, &mut v),
                Record::Log(l) => self.log(l, at, &mut v),
                Record::Lookup(l) => self.lookup(l, at, &mut v),
                Record::Promotion(p) => self.promotion(&p.database, p.observed_ns, at),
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
        }
        self.violations = v;
        let after: u64 = self.violations.counts().values().sum();
        usize::try_from(after - before).unwrap_or(usize::MAX)
    }

    fn write(&mut self, w: &Write, at: OpRef, v: &mut Violations) {
        let element_key = (w.database.clone(), w.element.clone());
        let state = self
            .elements
            .entry(element_key.clone())
            .or_insert_with(|| ElementState {
                key: w.key.clone(),
                ok: None,
                unknown: false,
                failed_at: None,
                seen_ns: w.return_ns,
            });
        state.seen_ns = w.return_ns;
        match w.result {
            ResultClass::Ok => {
                state.ok = w.commit_sequence.zip(w.incarnation);
            }
            ResultClass::Unknown => state.unknown = true,
            ResultClass::Failed => {
                state.failed_at.get_or_insert(at);
            }
        }
        self.expiry
            .push_back((w.return_ns, Expiring::Element(element_key.0, element_key.1)));
        self.idempotency(w, at, v);
        let (ResultClass::Ok, Some(position)) = (w.result, w.position) else {
            return;
        };
        let window_ns = self.config.window_ns;
        let window = self.key(&w.database, &w.key, w.return_ns);
        // A replay took effect at an earlier attempt, whose invoke the
        // window may no longer hold.
        if !w.replayed
            && let Some((h, h_at)) = window.floor.before(w.invoke_ns)
            && position <= h
        {
            v.push(Violation::new(
                V::FutureRead,
                format!(
                    "{}: append at {position} began after length {h} was observed",
                    w.key
                ),
                &[h_at, at],
            ));
        }
        window
            .floor
            .contribute(w.return_ns, position, at, window_ns);
        if let Some(sequence) = w.commit_sequence {
            window.writes.insert(sequence, (position, at));
            while window.writes.len() > MAX_KEY_POSITIONS {
                window.writes.pop_first();
            }
        }
        Self::place(window, &w.key, position, &w.element, at, v);
    }

    fn read(&mut self, r: &Read, at: OpRef, v: &mut Violations) {
        let length = r.length.unwrap_or(0);
        for entry in &r.tail {
            if let Some(state) = self
                .elements
                .get(&(r.database.clone(), entry.element.clone()))
            {
                if let Some(failed) = state.failed_at
                    && state.ok.is_none()
                    && !state.unknown
                {
                    v.push(Violation::new(
                        V::FailedWriteVisible,
                        format!("failed append {} to {} was read", entry.element, state.key),
                        &[failed, at],
                    ));
                }
                if state.key != r.key {
                    v.push(Violation::new(
                        V::ElementInWrongKey,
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
        if let Some(snapshot) = r.snapshot {
            window.observe(snapshot, length, at);
        }
        if r.policy == ReadPolicy::Primary {
            if let Some((h, h_at)) = window.floor.before(r.invoke_ns)
                && length < h
            {
                v.push(Violation::new(
                    V::StaleRead,
                    format!(
                        "{}: a linearizable read of length {length} began after length {h}",
                        r.key
                    ),
                    &[h_at, at],
                ));
            }
            window.floor.contribute(r.return_ns, length, at, window_ns);
        }
        if let (ReadPolicy::Causal, Some(token)) = (r.policy, r.token_sequence)
            && let Some((h, h_at)) = window.covered(token)
            && length < h
        {
            v.push(Violation::new(
                V::CausalReadMissingWrite,
                format!(
                    "{}: a causal read with token {token} has length {length} below position {h}",
                    r.key
                ),
                &[h_at, at],
            ));
        }
        if let Some(snapshot) = r.snapshot
            && let Some((h, h_at)) = window.covered(snapshot)
            && length < h
        {
            v.push(Violation::new(
                V::ReadSnapshotInconsistent,
                format!(
                    "{}: a read at snapshot {snapshot} has length {length} below position {h}",
                    r.key
                ),
                &[h_at, at],
            ));
        }
        for entry in &r.tail {
            Self::place(window, &r.key, entry.position, &entry.element, at, v);
        }
    }

    /// A checkpoint log: every position the window saw beyond its length was
    /// lost, and every element it carries must agree with the window.
    fn log(&mut self, l: &LogChunk, at: OpRef, v: &mut Violations) {
        if !self.meta.checkpoints.contains_key(&l.checkpoint) {
            return;
        }
        let now = self.now_ns;
        let id = (l.database.clone(), l.key.clone());
        if l.offset == 0
            && let Some(window) = self.keys.get(&id)
        {
            for (&position, (element, seen_at)) in window.positions.range(l.length + 1..) {
                let state = self.elements.get(&(l.database.clone(), element.clone()));
                let (class, what) = match state {
                    Some(s)
                        if s.ok.is_some_and(|(sequence, incarnation)| {
                            !self.meta.excused(&l.database, incarnation, sequence)
                        }) =>
                    {
                        (V::LostAcknowledgedWrite, "acknowledged")
                    }
                    Some(s) if s.unknown && s.ok.is_none() => (V::UnstableUnknownWrite, "unknown"),
                    _ => (V::NonPrefixRead, "observed"),
                };
                v.push(Violation::new(
                    class,
                    format!(
                        "{}: {what} {element} at position {position} is beyond the {} log's \
                         length {}",
                        l.key, l.node, l.length
                    ),
                    &[*seen_at, at],
                ));
            }
        }
        let window = self.key(&l.database, &l.key, now);
        for (index, element) in l.elements.iter().enumerate() {
            Self::place(window, &l.key, l.offset + index as u64 + 1, element, at, v);
        }
    }

    fn lookup(&mut self, l: &Lookup, at: OpRef, v: &mut Violations) {
        let Some(stored) = self
            .stored
            .get(&(l.database.clone(), l.idempotency_key.clone()))
        else {
            return;
        };
        let disagrees = match &stored.sequence {
            Some((sequence, incarnation)) => {
                !self.meta.excused(&l.database, *incarnation, *sequence)
                    && (l.commit_sequence != Some(*sequence) || l.outcome_digest != stored.outcome)
            }
            None => l.found && !stored.unknown,
        };
        if disagrees {
            v.push(Violation::new(
                V::OutcomeLookupDisagrees,
                format!(
                    "idempotency key {}: a lookup disagrees with the recorded outcome",
                    l.idempotency_key
                ),
                &[stored.at, at],
            ));
        }
    }

    /// An accepted profile B promotion: each key keeps its positions through
    /// the last acknowledged write at or below the follower frontier.
    fn promotion(&mut self, database: &str, promoted_ns: u64, at: OpRef) {
        if self.meta.profiles.get(database) != Some(&Profile::B) {
            return;
        }
        let Some(Some(fence)) = self.meta.promotions.get(&at).copied() else {
            return;
        };
        let after = self.meta.fences[fence].after;
        let window_ns = self.config.window_ns;
        for ((db, _), window) in &mut self.keys {
            if db != database {
                continue;
            }
            let survivor = window.surviving(after);
            window.writes.retain(|&sequence, _| sequence <= after);
            window.observed.retain(|&snapshot, _| snapshot <= after);
            let cut = survivor.map_or(0, |(position, _)| position);
            let _lost = window.positions.split_off(&(cut + 1));
            window.floor = RealTimeFloor::default();
            if let Some((position, survivor_at)) = survivor {
                window
                    .floor
                    .contribute(promoted_ns, position, survivor_at, window_ns);
            }
        }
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

    /// Whether nothing has expired yet, so the window holds every attempt.
    fn whole_history(&self) -> bool {
        self.first_ns
            .is_some_and(|first| self.now_ns.saturating_sub(self.config.window_ns) <= first)
    }

    fn idempotency(&mut self, w: &Write, at: OpRef, v: &mut Violations) {
        let id = (w.database.clone(), w.idempotency_key.clone());
        let ok = w.result == ResultClass::Ok;
        let whole = self.whole_history();
        let Some(stored) = self.stored.get_mut(&id) else {
            if ok && w.replayed && whole {
                v.push(Violation::new(
                    V::ReplayFlagInconsistent,
                    format!(
                        "idempotency key {} reported a replay of no earlier attempt",
                        w.idempotency_key
                    ),
                    &[at],
                ));
            }
            self.stored.insert(
                id.clone(),
                Stored {
                    input: w.input_digest.clone(),
                    sequence: w.commit_sequence.zip(w.incarnation),
                    outcome: w.outcome_digest.clone(),
                    unknown: w.result == ResultClass::Unknown,
                    stored: w.result != ResultClass::Failed,
                    at,
                    seen_ns: w.return_ns,
                },
            );
            self.expiry
                .push_back((w.return_ns, Expiring::Stored(id.0, id.1)));
            return;
        };
        stored.seen_ns = w.return_ns;
        if stored.input != w.input_digest {
            if !ok {
                return;
            }
            if stored.sequence.is_some() {
                v.push(Violation::new(
                    V::IdempotencyInputNotRefused,
                    format!(
                        "idempotency key {} accepted a different input",
                        w.idempotency_key
                    ),
                    &[stored.at, at],
                ));
                return;
            }
            // No input had committed: the one that does is canonical.
            *stored = Stored {
                input: w.input_digest.clone(),
                sequence: None,
                outcome: None,
                unknown: false,
                stored: false,
                at,
                seen_ns: w.return_ns,
            };
        }
        match w.result {
            ResultClass::Failed => return,
            ResultClass::Unknown => {
                stored.unknown = true;
                stored.stored = true;
                return;
            }
            ResultClass::Ok => {}
        }
        if w.replayed && !stored.stored {
            v.push(Violation::new(
                V::ReplayFlagInconsistent,
                format!(
                    "idempotency key {} reported a replay with no earlier attempt that could \
                     have stored it",
                    w.idempotency_key
                ),
                &[stored.at, at],
            ));
        }
        stored.stored = true;
        let this = w.commit_sequence.zip(w.incarnation);
        match stored.sequence {
            None => {
                stored.sequence = this;
                stored.outcome = w.outcome_digest.clone();
                stored.at = at;
            }
            Some((sequence, incarnation)) if Some((sequence, incarnation)) != this => {
                if self.meta.excused(&w.database, incarnation, sequence) {
                    // The stored outcome was lost; the key executed again.
                    stored.sequence = this;
                    stored.outcome = w.outcome_digest.clone();
                    stored.at = at;
                } else {
                    v.push(Violation::new(
                        V::DuplicateEffect,
                        format!(
                            "idempotency key {} committed at {sequence} and again",
                            w.idempotency_key
                        ),
                        &[stored.at, at],
                    ));
                }
            }
            Some((sequence, _)) => {
                if !w.replayed {
                    v.push(Violation::new(
                        V::ReplayFlagInconsistent,
                        format!(
                            "idempotency key {} returned its stored outcome at {sequence} \
                             without reporting a replay",
                            w.idempotency_key
                        ),
                        &[stored.at, at],
                    ));
                }
                if stored.outcome != w.outcome_digest {
                    v.push(Violation::new(
                        V::IdempotencyOutcomeDiverged,
                        format!(
                            "idempotency key {} returned two outcomes",
                            w.idempotency_key
                        ),
                        &[stored.at, at],
                    ));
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
