//! The complete check: every invariant over the whole history.
//!
//! After the shared time-ordered pass, the per-key model is checked by
//! sort-merge joins over scratch files, each linear in the history (plus the
//! sort) and bounded in memory by the sorter's run limit, one key's
//! 256-element ring, and the per-element group being joined:
//!
//! 1. by idempotency key: one stored outcome and one effect per key, a
//!    different input refused, and each append's resolved status;
//! 2. by key and position: the final logs agree on every live node, and every
//!    read and checkpoint log is a prefix of that one order;
//! 3. by element: no acknowledged write lost, no failed write visible, no
//!    unknown write that was read and then vanished, no phantom or duplicate;
//! 4. by key and time: linearizable primary reads and writes (versions are
//!    positions and lengths), and by database and time, commit order against
//!    real time;
//! 5. by key and commit sequence: causal reads contain every write up to
//!    their token;
//! 6. by commit sequence: no two writes share one;
//! 7. by event: every committed intent reaches each consumer once, nothing
//!    uncommitted is delivered, and outbox rows equal committed intents.
//!
//! Profile B's accepted-loss range, derived from the fence's follower
//! frontier, is the only excuse for a missing acknowledged write.

use super::classify::idempotency_reuse_code;
use super::global::Global;
use super::meta::{Config, Meta};
use super::record::{MAX_TAIL, ReadPolicy, Record, ResultClass, TailEntry};
use super::report::{OpRef, Report, Violation, ViolationClass as V, Violations, excerpt};
use super::sort::ExternalSorter;
use super::stream::Merged;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

/// The checker's identity, recorded in receipts.
pub const CHECKER: &str = "riffdb-history-oracle/v1";

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct IdemFact {
    database: String,
    idempotency_key: String,
    invoke: u64,
    worker: String,
    op: String,
    attempt: u8,
    ret: u64,
    result: ResultClass,
    error: Option<String>,
    sequence: Option<u64>,
    incarnation: Option<u64>,
    outcome: Option<String>,
    input: String,
    key: String,
    element: String,
    position: Option<u64>,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum Status {
    Ok {
        sequence: u64,
        incarnation: u64,
        ret: u64,
    },
    Failed,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum ElemPayload {
    Write {
        key: String,
        status: Status,
        first_invoke: u64,
        position: Option<u64>,
        excused: bool,
    },
    Final {
        key: String,
        position: u64,
    },
    Observed {
        key: String,
        position: u64,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct ElemFact {
    database: String,
    element: String,
    payload: ElemPayload,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum PosPayload {
    Final {
        node: String,
        element: String,
    },
    Interim {
        checkpoint: String,
        node: String,
        element: String,
    },
    Read {
        tail: Vec<TailEntry>,
    },
    Length {
        checkpoint: String,
        node: String,
        length: u64,
        final_log: bool,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct PosFact {
    database: String,
    key: String,
    position: u64,
    payload: PosPayload,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct RtFact {
    database: String,
    scope: String,
    time: u64,
    /// 0 query at invoke, 1 contribution at return: a query precedes a
    /// contribution at the same instant, so precedence is strict.
    phase: u8,
    version: u64,
    write: bool,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct CausalFact {
    database: String,
    key: String,
    sequence: u64,
    /// 0 a write at its sequence, 1 a read at its token.
    phase: u8,
    value: u64,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct SeqFact {
    database: String,
    sequence: u64,
    element: String,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum EventPayload {
    Intent { sequence: u64 },
    Effect { consumer: String },
    Outbox { checkpoint: String },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct EventFact {
    database: String,
    event_id: String,
    payload: EventPayload,
    at: OpRef,
}

struct Sorters {
    idem: ExternalSorter<IdemFact>,
    elem: ExternalSorter<ElemFact>,
    pos: ExternalSorter<PosFact>,
    rt: ExternalSorter<RtFact>,
    causal: ExternalSorter<CausalFact>,
    seq: ExternalSorter<SeqFact>,
    event: ExternalSorter<EventFact>,
}

/// Checks a complete history: every file, every invariant.
///
/// `scratch` must be an empty directory the check may fill with sort runs;
/// it is left empty.
///
/// # Errors
///
/// Fails only if a file or the scratch directory cannot be read or written;
/// every defect in the history itself is a violation in the report.
pub fn check_complete(files: &[PathBuf], scratch: &Path, config: &Config) -> io::Result<Report> {
    let mut v = Violations::default();
    let meta = Meta::scan(files, &mut v)?;
    let limit = config.run_limit;
    let mut s = Sorters {
        idem: ExternalSorter::new(scratch, "idem", limit),
        elem: ExternalSorter::new(scratch, "elem", limit),
        pos: ExternalSorter::new(scratch, "pos", limit),
        rt: ExternalSorter::new(scratch, "rt", limit),
        causal: ExternalSorter::new(scratch, "causal", limit),
        seq: ExternalSorter::new(scratch, "seq", limit),
        event: ExternalSorter::new(scratch, "event", limit),
    };
    let mut global = Global::new(config.clone());
    let mut merged = Merged::open(files, &mut v)?;
    while let Some(located) = merged.next(&mut v)? {
        global.observe(&meta, &located, &mut v);
        let at = located.at;
        match located.record {
            Record::Write(w) => s.idem.push(IdemFact {
                database: w.database,
                idempotency_key: w.idempotency_key,
                invoke: w.invoke_ns,
                worker: located.worker.to_string(),
                op: w.op,
                attempt: w.attempt,
                ret: w.return_ns,
                result: w.result,
                error: w.error,
                sequence: w.commit_sequence,
                incarnation: w.incarnation,
                outcome: w.outcome_digest,
                input: w.input_digest,
                key: w.key,
                element: w.element,
                position: w.position,
                at,
            })?,
            Record::Read(r) if r.result == ResultClass::Ok => {
                let length = r.length.unwrap_or(0);
                if r.policy == ReadPolicy::Primary {
                    linearizable(
                        &mut s.rt,
                        &r.database,
                        &r.key,
                        r.invoke_ns,
                        r.return_ns,
                        length,
                        at,
                    )?;
                }
                if r.policy == ReadPolicy::Causal {
                    s.causal.push(CausalFact {
                        database: r.database.clone(),
                        key: r.key.clone(),
                        sequence: r.token_sequence.unwrap_or(0),
                        phase: 1,
                        value: length,
                        at,
                    })?;
                }
                s.pos.push(PosFact {
                    database: r.database,
                    key: r.key,
                    position: length,
                    payload: PosPayload::Read { tail: r.tail },
                    at,
                })?;
            }
            Record::Log(l) => {
                let Some(checkpoint) = meta.checkpoints.get(&l.checkpoint) else {
                    v.push(Violation::new(
                        V::MalformedHistory,
                        format!("log chunk of unknown checkpoint {}", l.checkpoint),
                        &[at],
                    ));
                    continue;
                };
                let final_log = checkpoint.final_checkpoint;
                if l.offset == 0 {
                    s.pos.push(PosFact {
                        database: l.database.clone(),
                        key: l.key.clone(),
                        position: u64::MAX,
                        payload: PosPayload::Length {
                            checkpoint: l.checkpoint.clone(),
                            node: l.node.clone(),
                            length: l.length,
                            final_log,
                        },
                        at,
                    })?;
                    linearizable(
                        &mut s.rt,
                        &l.database,
                        &l.key,
                        checkpoint.started_ns,
                        checkpoint.reached_ns,
                        l.length,
                        at,
                    )?;
                }
                for (index, element) in l.elements.into_iter().enumerate() {
                    let payload = if final_log {
                        PosPayload::Final {
                            node: l.node.clone(),
                            element,
                        }
                    } else {
                        PosPayload::Interim {
                            checkpoint: l.checkpoint.clone(),
                            node: l.node.clone(),
                            element,
                        }
                    };
                    s.pos.push(PosFact {
                        database: l.database.clone(),
                        key: l.key.clone(),
                        position: l.offset + index as u64 + 1,
                        payload,
                        at,
                    })?;
                }
            }
            Record::EventIntent(e) => s.event.push(EventFact {
                database: e.database,
                event_id: e.event_id,
                payload: EventPayload::Intent {
                    sequence: e.commit_sequence,
                },
                at,
            })?,
            Record::Effect(e) => s.event.push(EventFact {
                database: e.database,
                event_id: e.event_id,
                payload: EventPayload::Effect {
                    consumer: e.consumer,
                },
                at,
            })?,
            Record::Outbox(o) => {
                for event_id in o.event_ids {
                    s.event.push(EventFact {
                        database: o.database.clone(),
                        event_id,
                        payload: EventPayload::Outbox {
                            checkpoint: o.checkpoint.clone(),
                        },
                        at,
                    })?;
                }
            }
            _ => {}
        }
    }
    let (totals, windows) = global.finish(&meta, &mut v);
    for database in meta.base_version.keys() {
        if !meta.final_checkpoint.contains_key(database) {
            v.push(Violation::new(
                V::MalformedHistory,
                format!("database {database} has operations but no final checkpoint"),
                &[],
            ));
        }
    }
    idempotency(s.idem, &mut s.elem, &meta, &mut v)?;
    positions(s.pos, &mut s.elem, &meta, &mut v)?;
    elements(s.elem, &mut s.rt, &mut s.causal, &mut s.seq, &meta, &mut v)?;
    real_time(s.rt, &mut v)?;
    causal(s.causal, &mut v)?;
    sequences(s.seq, &mut v)?;
    events(s.event, &meta, &mut v)?;
    let counterexample = excerpt(files, v.listed())?;
    Ok(Report {
        mode: "complete",
        checker: CHECKER,
        totals,
        counts: v.counts().clone(),
        violations: v.listed().to_vec(),
        counterexample,
        windows,
    })
}

fn linearizable(
    rt: &mut ExternalSorter<RtFact>,
    database: &str,
    key: &str,
    invoke: u64,
    ret: u64,
    version: u64,
    at: OpRef,
) -> io::Result<()> {
    for (time, phase) in [(invoke, 0), (ret, 1)] {
        rt.push(RtFact {
            database: database.to_owned(),
            scope: key.to_owned(),
            time,
            phase,
            version,
            write: false,
            at,
        })?;
    }
    Ok(())
}

/// Groups consecutive facts by a key, streaming.
fn groups<T, K: PartialEq>(
    stream: impl Iterator<Item = io::Result<T>>,
    key: impl Fn(&T) -> K,
    mut each: impl FnMut(Vec<T>) -> io::Result<()>,
) -> io::Result<()> {
    let mut group: Vec<T> = Vec::new();
    for fact in stream {
        let fact = fact?;
        if group.first().is_some_and(|first| key(first) != key(&fact)) {
            each(std::mem::take(&mut group))?;
        }
        group.push(fact);
    }
    if !group.is_empty() {
        each(group)?;
    }
    Ok(())
}

fn idempotency(
    sorter: ExternalSorter<IdemFact>,
    elem: &mut ExternalSorter<ElemFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.idempotency_key.clone()),
        |group| {
            let first = &group[0];
            let canonical = first.input.clone();
            let mut ok: Option<&IdemFact> = None;
            let (mut unknown, mut failed) = (false, false);
            for fact in &group {
                if fact.input != canonical {
                    if fact.result == ResultClass::Ok {
                        v.push(Violation::new(
                            V::IdempotencyInputNotRefused,
                            format!(
                                "idempotency key {} accepted a different input instead of {}",
                                fact.idempotency_key,
                                idempotency_reuse_code()
                            ),
                            &[first.at, fact.at],
                        ));
                    } else if fact.element != first.element {
                        // A refused reuse is a failed write of its own
                        // element: that element must never be visible.
                        elem.push(ElemFact {
                            database: fact.database.clone(),
                            element: fact.element.clone(),
                            payload: ElemPayload::Write {
                                key: fact.key.clone(),
                                status: Status::Failed,
                                first_invoke: fact.invoke,
                                position: None,
                                excused: false,
                            },
                            at: fact.at,
                        })?;
                    }
                    continue;
                }
                match fact.result {
                    ResultClass::Ok => match ok {
                        None => ok = Some(fact),
                        Some(previous) => {
                            if previous.sequence != fact.sequence {
                                let lost = meta.excused(
                                    &previous.database,
                                    previous.incarnation.unwrap_or(0),
                                    previous.sequence.unwrap_or(0),
                                );
                                if lost {
                                    ok = Some(fact);
                                } else {
                                    v.push(Violation::new(
                                        V::DuplicateEffect,
                                        format!(
                                            "idempotency key {} committed at {} and again at {}",
                                            fact.idempotency_key,
                                            previous.sequence.unwrap_or(0),
                                            fact.sequence.unwrap_or(0)
                                        ),
                                        &[previous.at, fact.at],
                                    ));
                                }
                            } else if previous.outcome != fact.outcome {
                                v.push(Violation::new(
                                    V::IdempotencyOutcomeDiverged,
                                    format!(
                                        "idempotency key {} returned two stored outcomes",
                                        fact.idempotency_key
                                    ),
                                    &[previous.at, fact.at],
                                ));
                            }
                        }
                    },
                    ResultClass::Unknown => unknown = true,
                    ResultClass::Failed => failed = true,
                }
            }
            let canonical_first = group
                .iter()
                .find(|fact| fact.input == canonical)
                .unwrap_or(first);
            let (status, excused, position, at) = match ok {
                Some(fact) => {
                    let sequence = fact.sequence.unwrap_or(0);
                    let incarnation = fact.incarnation.unwrap_or(0);
                    (
                        Status::Ok {
                            sequence,
                            incarnation,
                            ret: fact.ret,
                        },
                        meta.excused(&fact.database, incarnation, sequence),
                        fact.position,
                        fact.at,
                    )
                }
                None if unknown => (
                    Status::Unknown,
                    meta.unknown_excused(&first.database, canonical_first.invoke),
                    None,
                    canonical_first.at,
                ),
                None => {
                    debug_assert!(failed);
                    (Status::Failed, false, None, canonical_first.at)
                }
            };
            elem.push(ElemFact {
                database: canonical_first.database.clone(),
                element: canonical_first.element.clone(),
                payload: ElemPayload::Write {
                    key: canonical_first.key.clone(),
                    status,
                    first_invoke: canonical_first.invoke,
                    position,
                    excused,
                },
                at,
            })
        },
    )
}

/// One live node's final-log entry at a position: node, element, record.
type FinalEntry = (String, String, OpRef);

/// One key's sweep over positions.
struct KeySweep {
    database: String,
    key: String,
    final_nodes: Vec<String>,
    ring: VecDeque<(u64, String, OpRef)>,
    current: Option<(u64, Vec<FinalEntry>)>,
    last_final: u64,
    counts: BTreeMap<(String, String), u64>,
    lengths: BTreeMap<(String, String), (u64, bool, OpRef)>,
}

impl KeySweep {
    fn new(database: &str, key: &str, meta: &Meta) -> Self {
        let final_nodes = meta
            .final_checkpoint
            .get(database)
            .and_then(|id| meta.checkpoints.get(id))
            .map(|c| c.nodes.clone())
            .unwrap_or_default();
        Self {
            database: database.to_owned(),
            key: key.to_owned(),
            final_nodes,
            ring: VecDeque::with_capacity(MAX_TAIL + 1),
            current: None,
            last_final: 0,
            counts: BTreeMap::new(),
            lengths: BTreeMap::new(),
        }
    }

    /// Settles the final entries gathered at one position.
    fn settle(
        &mut self,
        elem: &mut ExternalSorter<ElemFact>,
        v: &mut Violations,
    ) -> io::Result<()> {
        let Some((position, entries)) = self.current.take() else {
            return Ok(());
        };
        let refs: Vec<OpRef> = entries.iter().map(|(_, _, at)| *at).collect();
        if position != self.last_final + 1 {
            v.push(Violation::new(
                V::ReplicaLogsDiffer,
                format!(
                    "{}: final log skips from {} to {position}",
                    self.key, self.last_final
                ),
                &refs,
            ));
        }
        self.last_final = position;
        let mut nodes: Vec<&str> = entries.iter().map(|(node, _, _)| node.as_str()).collect();
        nodes.sort_unstable();
        nodes.dedup();
        let agreed = entries
            .iter()
            .all(|(_, element, _)| *element == entries[0].1);
        if !agreed || nodes.len() != entries.len() || nodes.len() != self.final_nodes.len() {
            v.push(Violation::new(
                V::ReplicaLogsDiffer,
                format!(
                    "{}: live nodes' final logs differ at position {position}",
                    self.key
                ),
                &refs,
            ));
        }
        let (_, element, at) = entries[0].clone();
        elem.push(ElemFact {
            database: self.database.clone(),
            element: element.clone(),
            payload: ElemPayload::Final {
                key: self.key.clone(),
                position,
            },
            at,
        })?;
        self.ring.push_back((position, element, at));
        if self.ring.len() > MAX_TAIL {
            self.ring.pop_front();
        }
        Ok(())
    }

    fn at_position(&self, position: u64) -> Option<&(u64, String, OpRef)> {
        let first = self.ring.front()?.0;
        let index = usize::try_from(position.checked_sub(first)?).ok()?;
        self.ring.get(index).filter(|entry| entry.0 == position)
    }

    fn observe(
        &mut self,
        position: u64,
        element: String,
        at: OpRef,
        elem: &mut ExternalSorter<ElemFact>,
    ) -> io::Result<bool> {
        let matches = self
            .at_position(position)
            .is_some_and(|(_, expected, _)| *expected == element);
        if !matches {
            elem.push(ElemFact {
                database: self.database.clone(),
                element,
                payload: ElemPayload::Observed {
                    key: self.key.clone(),
                    position,
                },
                at,
            })?;
        }
        Ok(matches)
    }

    fn fact(
        &mut self,
        fact: PosFact,
        elem: &mut ExternalSorter<ElemFact>,
        v: &mut Violations,
    ) -> io::Result<()> {
        if self
            .current
            .as_ref()
            .is_some_and(|(p, _)| *p != fact.position)
            || !matches!(fact.payload, PosPayload::Final { .. })
        {
            self.settle(elem, v)?;
        }
        match fact.payload {
            PosPayload::Final { node, element } => {
                *self
                    .counts
                    .entry((String::new(), node.clone()))
                    .or_default() += 1;
                self.current
                    .get_or_insert_with(|| (fact.position, Vec::new()))
                    .1
                    .push((node, element, fact.at));
            }
            PosPayload::Interim {
                checkpoint,
                node,
                element,
            } => {
                *self.counts.entry((checkpoint, node)).or_default() += 1;
                self.observe(fact.position, element, fact.at, elem)?;
            }
            PosPayload::Read { tail } => {
                for entry in tail {
                    self.observe(entry.position, entry.element, fact.at, elem)?;
                }
            }
            PosPayload::Length {
                checkpoint,
                node,
                length,
                final_log,
            } => {
                let key = if final_log {
                    (String::new(), node)
                } else {
                    (checkpoint, node)
                };
                if self
                    .lengths
                    .insert(key, (length, final_log, fact.at))
                    .is_some()
                {
                    v.push(Violation::new(
                        V::MalformedHistory,
                        format!("{}: a node's checkpoint log starts twice", self.key),
                        &[fact.at],
                    ));
                }
            }
        }
        Ok(())
    }

    fn finish(mut self, elem: &mut ExternalSorter<ElemFact>, v: &mut Violations) -> io::Result<()> {
        self.settle(elem, v)?;
        for (key, (length, final_log, at)) in &self.lengths {
            let seen = self.counts.get(key).copied().unwrap_or(0);
            if seen != *length {
                v.push(Violation::new(
                    V::MalformedHistory,
                    format!(
                        "{}: a log declares {length} elements but carries {seen}",
                        self.key
                    ),
                    &[*at],
                ));
            }
            if *final_log && *length != self.last_final {
                v.push(Violation::new(
                    V::ReplicaLogsDiffer,
                    format!(
                        "{}: node {} has {length} elements where the order has {}",
                        self.key, key.1, self.last_final
                    ),
                    &[*at],
                ));
            }
        }
        let missing = self
            .final_nodes
            .iter()
            .filter(|node| !self.lengths.contains_key(&(String::new(), (*node).clone())))
            .count();
        if missing > 0 {
            v.push(Violation::new(
                V::ReplicaLogsDiffer,
                format!("{}: {missing} live node(s) exported no final log", self.key),
                &[],
            ));
        }
        Ok(())
    }
}

fn positions(
    sorter: ExternalSorter<PosFact>,
    elem: &mut ExternalSorter<ElemFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    let mut sweep: Option<KeySweep> = None;
    for fact in sorter.finish()? {
        let fact = fact?;
        if sweep
            .as_ref()
            .is_none_or(|s| s.database != fact.database || s.key != fact.key)
        {
            if let Some(done) = sweep.take() {
                done.finish(elem, v)?;
            }
            sweep = Some(KeySweep::new(&fact.database, &fact.key, meta));
        }
        if let Some(sweep) = sweep.as_mut() {
            sweep.fact(fact, elem, v)?;
        }
    }
    if let Some(done) = sweep.take() {
        done.finish(elem, v)?;
    }
    Ok(())
}

fn elements(
    sorter: ExternalSorter<ElemFact>,
    rt: &mut ExternalSorter<RtFact>,
    causal: &mut ExternalSorter<CausalFact>,
    seq: &mut ExternalSorter<SeqFact>,
    _meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.element.clone()),
        |group| {
            let database = group[0].database.clone();
            let element = group[0].element.clone();
            let mut writes = Vec::new();
            let mut finals = Vec::new();
            let mut observed: Option<(u64, OpRef)> = None;
            for fact in &group {
                match &fact.payload {
                    ElemPayload::Write { .. } => writes.push(fact),
                    ElemPayload::Final { position, .. } => finals.push((*position, fact.at)),
                    ElemPayload::Observed { position, .. } => {
                        observed.get_or_insert((*position, fact.at));
                    }
                }
            }
            let observed_at = observed.map(|(_, at)| at);
            let seen: Vec<OpRef> = finals
                .first()
                .map(|(_, at)| *at)
                .into_iter()
                .chain(observed_at)
                .collect();
            if writes.len() > 1 {
                v.push(Violation::new(
                    V::ElementReused,
                    format!("element {element} was appended by two operations"),
                    &[writes[0].at, writes[1].at],
                ));
            }
            if finals.len() > 1 {
                v.push(Violation::new(
                    V::DuplicateEffect,
                    format!(
                        "element {element} is in the order twice, at {} and {}",
                        finals[0].0, finals[1].0
                    ),
                    &[finals[0].1, finals[1].1],
                ));
            }
            let Some(write) = writes.first() else {
                if !seen.is_empty() {
                    v.push(Violation::new(
                        V::PhantomWrite,
                        format!("element {element} was read but no write recorded it"),
                        &seen,
                    ));
                }
                return Ok(());
            };
            let ElemPayload::Write {
                key,
                status,
                first_invoke,
                position,
                excused,
            } = &write.payload
            else {
                return Ok(());
            };
            let final_position = finals.first().map(|(p, _)| *p);
            match (status, final_position) {
                (Status::Failed, _) if !seen.is_empty() => {
                    let mut refs = vec![write.at];
                    refs.extend(&seen);
                    v.push(Violation::new(
                        V::FailedWriteVisible,
                        format!("failed append {element} to {key} is visible"),
                        &refs,
                    ));
                    return Ok(());
                }
                (Status::Failed, _) => return Ok(()),
                (Status::Ok { sequence, .. }, None) if !excused => {
                    v.push(Violation::new(
                        V::LostAcknowledgedWrite,
                        format!(
                            "acknowledged append {element} to {key} at sequence {sequence} is \
                             not in the final log"
                        ),
                        &[write.at],
                    ));
                    return Ok(());
                }
                (Status::Unknown, None) if observed.is_some() && !excused => {
                    let mut refs = vec![write.at];
                    refs.extend(observed_at);
                    v.push(Violation::new(
                        V::UnstableUnknownWrite,
                        format!("unknown append {element} to {key} was read and then vanished"),
                        &refs,
                    ));
                    return Ok(());
                }
                (_, None) => return Ok(()),
                (_, Some(_)) => {}
            }
            let Some(final_position) = final_position else {
                return Ok(());
            };
            if let Some((p, at)) = observed {
                v.push(Violation::new(
                    V::NonPrefixRead,
                    format!(
                        "element {element} of {key} was read at position {p}; the order has it \
                         at {final_position}"
                    ),
                    &[at, finals[0].1],
                ));
            }
            if let Some(p) = position
                && *p != final_position
            {
                v.push(Violation::new(
                    V::NonPrefixRead,
                    format!(
                        "append {element} of {key} was acknowledged at position {p}; the order \
                         has it at {final_position}"
                    ),
                    &[write.at, finals[0].1],
                ));
            }
            rt.push(RtFact {
                database: database.clone(),
                scope: key.clone(),
                time: *first_invoke,
                phase: 0,
                version: final_position,
                write: true,
                at: write.at,
            })?;
            if let Status::Ok { sequence, ret, .. } = status {
                rt.push(RtFact {
                    database: database.clone(),
                    scope: key.clone(),
                    time: *ret,
                    phase: 1,
                    version: final_position,
                    write: true,
                    at: write.at,
                })?;
                for (time, phase) in [(*first_invoke, 0), (*ret, 1)] {
                    rt.push(RtFact {
                        database: database.clone(),
                        scope: String::new(),
                        time,
                        phase,
                        version: *sequence,
                        write: true,
                        at: write.at,
                    })?;
                }
                causal.push(CausalFact {
                    database: database.clone(),
                    key: key.clone(),
                    sequence: *sequence,
                    phase: 0,
                    value: final_position,
                    at: write.at,
                })?;
                seq.push(SeqFact {
                    database,
                    sequence: *sequence,
                    element,
                    at: write.at,
                })?;
            }
            Ok(())
        },
    )
}

fn real_time(sorter: ExternalSorter<RtFact>, v: &mut Violations) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.scope.clone()),
        |group| {
            let global = group[0].scope.is_empty();
            let mut highest: Option<(u64, bool, OpRef)> = None;
            for fact in &group {
                if fact.phase == 1 {
                    if highest.is_none_or(|(h, _, _)| fact.version > h) {
                        highest = Some((fact.version, fact.write, fact.at));
                    }
                    continue;
                }
                let Some((h, by_write, h_at)) = highest else {
                    continue;
                };
                let violated = if fact.write {
                    fact.version <= h
                } else {
                    fact.version < h
                };
                if !violated {
                    continue;
                }
                let (class, detail) = match (global, fact.write, by_write) {
                    (true, _, _) => (
                        V::WriteOrderContradictsRealTime,
                        format!(
                            "commit {} began after commit {h} was acknowledged",
                            fact.version
                        ),
                    ),
                    (false, true, true) => (
                        V::WriteOrderContradictsRealTime,
                        format!(
                            "{}: position {} began after position {h} was acknowledged",
                            fact.scope, fact.version
                        ),
                    ),
                    (false, true, false) => (
                        V::FutureRead,
                        format!(
                            "{}: a read of length {h} returned before the append at {} began",
                            fact.scope, fact.version
                        ),
                    ),
                    (false, false, _) => (
                        V::StaleRead,
                        format!(
                            "{}: a linearizable read of length {} began after length {h} was \
                             observed or acknowledged",
                            fact.scope, fact.version
                        ),
                    ),
                };
                v.push(Violation::new(class, detail, &[h_at, fact.at]));
            }
            Ok(())
        },
    )
}

fn causal(sorter: ExternalSorter<CausalFact>, v: &mut Violations) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.key.clone()),
        |group| {
            let mut highest: Option<(u64, OpRef)> = None;
            for fact in &group {
                if fact.phase == 0 {
                    if highest.is_none_or(|(h, _)| fact.value > h) {
                        highest = Some((fact.value, fact.at));
                    }
                } else if let Some((h, h_at)) = highest
                    && fact.value < h
                {
                    v.push(Violation::new(
                        V::CausalReadMissingWrite,
                        format!(
                            "{}: a causal read with token {} has length {} below position {h}",
                            fact.key, fact.sequence, fact.value
                        ),
                        &[h_at, fact.at],
                    ));
                }
            }
            Ok(())
        },
    )
}

fn sequences(sorter: ExternalSorter<SeqFact>, v: &mut Violations) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.sequence),
        |group| {
            if group.len() > 1 {
                v.push(Violation::new(
                    V::CommitSequenceReused,
                    format!(
                        "elements {} and {} share commit sequence {}",
                        group[0].element, group[1].element, group[0].sequence
                    ),
                    &[group[0].at, group[1].at],
                ));
            }
            Ok(())
        },
    )
}

fn events(sorter: ExternalSorter<EventFact>, meta: &Meta, v: &mut Violations) -> io::Result<()> {
    groups(
        sorter.finish()?,
        |f| (f.database.clone(), f.event_id.clone()),
        |group| {
            let database = &group[0].database;
            let event = &group[0].event_id;
            let mut intent: Option<(u64, OpRef)> = None;
            let mut effects: BTreeMap<&str, (u32, OpRef)> = BTreeMap::new();
            let mut outbox: BTreeMap<&str, OpRef> = BTreeMap::new();
            for fact in &group {
                match &fact.payload {
                    EventPayload::Intent { sequence } => {
                        if let Some((previous, at)) = intent
                            && previous != *sequence
                        {
                            v.push(Violation::new(
                                V::MalformedHistory,
                                format!("event {event} is exported at two commit sequences"),
                                &[at, fact.at],
                            ));
                        }
                        intent.get_or_insert((*sequence, fact.at));
                    }
                    EventPayload::Effect { consumer } => {
                        effects.entry(consumer).or_insert((0, fact.at)).0 += 1;
                    }
                    EventPayload::Outbox { checkpoint } => {
                        outbox.insert(checkpoint, fact.at);
                    }
                }
            }
            let Some((sequence, intent_at)) = intent else {
                if let Some((_, (_, at))) = effects.iter().next() {
                    v.push(Violation::new(
                        V::UncommittedIntentDelivered,
                        format!("event {event} was applied but never committed"),
                        &[*at],
                    ));
                }
                if let Some((checkpoint, at)) = outbox.iter().next() {
                    v.push(Violation::new(
                        V::OutboxDiffers,
                        format!("outbox at {checkpoint} holds uncommitted event {event}"),
                        &[*at],
                    ));
                }
                return Ok(());
            };
            let drained = meta
                .final_checkpoint
                .get(database)
                .and_then(|id| meta.checkpoints.get(id))
                .is_some_and(|c| sequence <= c.applied);
            for consumer in meta.consumers.get(database).into_iter().flatten() {
                let count = effects.get(consumer.as_str()).map_or(0, |(n, _)| *n);
                if count > 1 || (drained && count == 0) {
                    v.push(Violation::new(
                        V::ConsumerEffectNotConserved,
                        format!("event {event} was applied {count} times by consumer {consumer}"),
                        &[intent_at],
                    ));
                }
            }
            for (id, checkpoint) in &meta.checkpoints {
                if &checkpoint.database != database || !checkpoint.has_outbox {
                    continue;
                }
                let present = outbox.contains_key(id.as_str());
                if present != (sequence <= checkpoint.applied) {
                    v.push(Violation::new(
                        V::OutboxDiffers,
                        format!(
                            "outbox at {id} {} committed event {event} at {sequence}",
                            if present { "holds unexpected" } else { "lacks" }
                        ),
                        &[intent_at],
                    ));
                }
            }
            Ok(())
        },
    )
}
