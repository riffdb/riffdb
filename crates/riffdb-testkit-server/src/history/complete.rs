//! The complete check: every invariant over the whole history.
//!
//! After the shared time-ordered pass, the per-key model is checked by
//! sort-merge joins over scratch files. Each join streams its sorted facts
//! and folds each group into a bounded summary, so memory is bounded by the
//! sorters' byte budget, one key's 256-element ring, and the summaries, never
//! by history length or by the size of one group:
//!
//! 1. by idempotency key: one stored outcome and one effect per key, a
//!    different input refused, a truthful replay flag, outcome lookups that
//!    agree, and each append's resolved status;
//! 2. by key and position: the final logs agree on every live node, and every
//!    read and checkpoint log is a prefix of that one order;
//! 3. by element: no acknowledged write lost, no failed write visible, no
//!    unknown write that was read and then vanished, no element in another
//!    key, no phantom or duplicate;
//! 4. by key and time: linearizable primary reads and writes (versions are
//!    positions and lengths), and by database and time, commit order against
//!    real time;
//! 5. by key and commit sequence: causal reads contain every write up to
//!    their token, and every read every write up to its snapshot;
//! 6. by commit sequence: no two writes share one;
//! 7. by event: every committed intent reaches each consumer once, nothing
//!    uncommitted is delivered, and outbox rows equal committed intents.
//!
//! Profile B's accepted-loss range, derived from the fence's follower
//! frontier and confirmed by its promotion receipt, is the only excuse for a
//! missing acknowledged write. Each accepted promotion starts a new lineage:
//! real-time and snapshot order are checked within a lineage, and every
//! surviving write carries into the next.

use super::classify::idempotency_reuse_code;
use super::global::Global;
use super::meta::{Config, Meta, Observations};
use super::record::{MAX_TAIL, ReadPolicy, Record, ResultClass, TailEntry};
use super::report::{OpRef, Report, Violation, ViolationClass as V, Violations, excerpt};
use super::sort::{ExternalSorter, Footprint, allocation};
use super::stream::Merged;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

/// The checker's identity, recorded in receipts.
pub const CHECKER: &str = "riffdb-history-oracle/v2";

/// The most distinct inputs one idempotency key may be submitted with.
const MAX_INPUTS: usize = 16;

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct IdemFact {
    database: String,
    idempotency_key: String,
    invoke: u64,
    worker: String,
    op: String,
    attempt: u8,
    /// A same-key outcome lookup rather than an attempt.
    lookup: bool,
    ret: u64,
    result: ResultClass,
    error: Option<String>,
    sequence: Option<u64>,
    incarnation: Option<u64>,
    outcome: Option<String>,
    replayed: bool,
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
        /// For an unknown write, whether a same-key lookup found its outcome.
        lookup: Option<bool>,
    },
    Final {
        key: String,
        position: u64,
    },
    Observed {
        key: String,
        position: u64,
        snapshot: u64,
        ret: u64,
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
        snapshot: u64,
        ret: u64,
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
    lineage: u32,
    time: u64,
    /// 0 query at invoke, 1 contribution at return: a query precedes a
    /// contribution at the same instant, so precedence is strict.
    phase: u8,
    version: u64,
    write: bool,
    /// A version known to survive into every later lineage: a write in the
    /// final log, or a read at a snapshot at or below the next promotion's
    /// follower frontier.
    survives: bool,
    /// Whether the contribution floors its own lineage; a follower read
    /// only carries what survives.
    counts: bool,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct CausalFact {
    database: String,
    key: String,
    lineage: u32,
    sequence: u64,
    /// 0 a write at its sequence, 1 a causal read at its token, 2 a read at
    /// its snapshot.
    phase: u8,
    value: u64,
    /// A read at a snapshot at or below the next promotion's follower
    /// frontier: its length carries into later lineages.
    survives: bool,
    at: OpRef,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct SeqFact {
    database: String,
    lineage: u32,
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

fn opt(value: Option<&String>) -> usize {
    value.map_or(0, |v| allocation(v.len()))
}

impl Footprint for IdemFact {
    fn heap_bytes(&self) -> usize {
        allocation(self.database.len())
            + allocation(self.idempotency_key.len())
            + allocation(self.worker.len())
            + allocation(self.op.len())
            + opt(self.error.as_ref())
            + opt(self.outcome.as_ref())
            + allocation(self.input.len())
            + allocation(self.key.len())
            + allocation(self.element.len())
    }
}

impl Footprint for ElemFact {
    fn heap_bytes(&self) -> usize {
        let key = match &self.payload {
            ElemPayload::Write { key, .. }
            | ElemPayload::Final { key, .. }
            | ElemPayload::Observed { key, .. } => allocation(key.len()),
        };
        allocation(self.database.len()) + allocation(self.element.len()) + key
    }
}

impl Footprint for PosFact {
    fn heap_bytes(&self) -> usize {
        let payload = match &self.payload {
            PosPayload::Final { node, element } => {
                allocation(node.len()) + allocation(element.len())
            }
            PosPayload::Interim {
                checkpoint,
                node,
                element,
            } => allocation(checkpoint.len()) + allocation(node.len()) + allocation(element.len()),
            PosPayload::Read { tail, .. } => {
                allocation(std::mem::size_of_val(tail.as_slice()))
                    + tail
                        .iter()
                        .map(|t| allocation(t.element.len()))
                        .sum::<usize>()
            }
            PosPayload::Length {
                checkpoint, node, ..
            } => allocation(checkpoint.len()) + allocation(node.len()),
        };
        allocation(self.database.len()) + allocation(self.key.len()) + payload
    }
}

impl Footprint for RtFact {
    fn heap_bytes(&self) -> usize {
        allocation(self.database.len()) + allocation(self.scope.len())
    }
}

impl Footprint for CausalFact {
    fn heap_bytes(&self) -> usize {
        allocation(self.database.len()) + allocation(self.key.len())
    }
}

impl Footprint for SeqFact {
    fn heap_bytes(&self) -> usize {
        allocation(self.database.len()) + allocation(self.element.len())
    }
}

impl Footprint for EventFact {
    fn heap_bytes(&self) -> usize {
        let payload = match &self.payload {
            EventPayload::Intent { .. } => 0,
            EventPayload::Effect { consumer } => allocation(consumer.len()),
            EventPayload::Outbox { checkpoint } => allocation(checkpoint.len()),
        };
        allocation(self.database.len()) + allocation(self.event_id.len()) + payload
    }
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
/// it is left empty, whether the check succeeds or fails.
///
/// # Errors
///
/// Fails only if a file or the scratch directory cannot be read or written;
/// every defect in the history itself is a violation in the report.
pub fn check_complete(files: &[PathBuf], scratch: &Path, config: &Config) -> io::Result<Report> {
    let mut v = Violations::default();
    let meta = Meta::scan(files, config, &mut v)?;
    let budget = config.sort_bytes;
    let mut s = Sorters {
        idem: ExternalSorter::new(scratch, "idem", budget),
        elem: ExternalSorter::new(scratch, "elem", budget),
        pos: ExternalSorter::new(scratch, "pos", budget),
        rt: ExternalSorter::new(scratch, "rt", budget),
        causal: ExternalSorter::new(scratch, "causal", budget),
        seq: ExternalSorter::new(scratch, "seq", budget),
        event: ExternalSorter::new(scratch, "event", budget),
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
                lookup: false,
                ret: w.return_ns,
                result: w.result,
                error: w.error,
                sequence: w.commit_sequence,
                incarnation: w.incarnation,
                outcome: w.outcome_digest,
                replayed: w.replayed,
                input: w.input_digest,
                key: w.key,
                element: w.element,
                position: w.position,
                at,
            })?,
            Record::Lookup(l) => s.idem.push(IdemFact {
                database: l.database,
                idempotency_key: l.idempotency_key,
                invoke: l.invoke_ns,
                worker: located.worker.to_string(),
                op: String::new(),
                attempt: 0,
                lookup: true,
                ret: l.return_ns,
                result: if l.found {
                    ResultClass::Ok
                } else {
                    ResultClass::Failed
                },
                error: None,
                sequence: l.commit_sequence,
                incarnation: None,
                outcome: l.outcome_digest,
                replayed: false,
                input: String::new(),
                key: String::new(),
                element: String::new(),
                position: None,
                at,
            })?,
            Record::Read(r) if r.result == ResultClass::Ok => {
                let length = r.length.unwrap_or(0);
                let snapshot = r.snapshot.unwrap_or(0);
                let lineage = meta.lineage(&r.database, r.return_ns);
                let survives = meta.survives(&r.database, lineage, snapshot);
                let span = ReadSpan {
                    database: &r.database,
                    key: &r.key,
                    invoke: r.invoke_ns,
                    ret: r.return_ns,
                };
                linearizable(
                    &mut s.rt,
                    &span,
                    lineage,
                    length,
                    r.policy == ReadPolicy::Primary,
                    survives,
                    at,
                )?;
                let mut causal = |sequence, phase| {
                    s.causal.push(CausalFact {
                        database: r.database.clone(),
                        key: r.key.clone(),
                        lineage,
                        sequence,
                        phase,
                        value: length,
                        survives: survives && phase == 2,
                        at,
                    })
                };
                if let (ReadPolicy::Causal, Some(token)) = (r.policy, r.token_sequence) {
                    causal(token, 1)?;
                }
                causal(snapshot, 2)?;
                s.pos.push(PosFact {
                    database: r.database,
                    key: r.key,
                    position: length,
                    payload: PosPayload::Read {
                        tail: r.tail,
                        snapshot,
                        ret: r.return_ns,
                    },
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
                    let span = ReadSpan {
                        database: &l.database,
                        key: &l.key,
                        invoke: checkpoint.started_ns,
                        ret: checkpoint.reached_ns,
                    };
                    linearizable(
                        &mut s.rt,
                        &span,
                        meta.lineage(&l.database, checkpoint.reached_ns),
                        l.length,
                        true,
                        false,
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
        if !meta.profiles.contains_key(database) {
            v.push(Violation::new(
                V::MalformedHistory,
                format!(
                    "database {database} has operations but no profile in the manifest binding"
                ),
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

/// One read's interval and what it returned.
struct ReadSpan<'a> {
    database: &'a str,
    key: &'a str,
    invoke: u64,
    ret: u64,
}

/// A read's real-time facts: a primary read queries the floor at its invoke
/// and contributes at its return; any read whose snapshot survives the next
/// promotion carries its length into later lineages.
fn linearizable(
    rt: &mut ExternalSorter<RtFact>,
    r: &ReadSpan<'_>,
    lineage: u32,
    version: u64,
    primary: bool,
    survives: bool,
    at: OpRef,
) -> io::Result<()> {
    let fact = |time, phase| RtFact {
        database: r.database.to_owned(),
        scope: r.key.to_owned(),
        lineage,
        time,
        phase,
        version,
        write: false,
        survives,
        counts: primary,
        at,
    };
    if primary {
        rt.push(fact(r.invoke, 0))?;
    }
    if primary || survives {
        rt.push(fact(r.ret, 1))?;
    }
    Ok(())
}

/// Folds consecutive facts with one group key, streaming: `start` opens a
/// group's summary, `each` folds one fact into it, and `end` closes it.
fn fold<T, K: PartialEq, S>(
    stream: impl Iterator<Item = io::Result<T>>,
    key: impl Fn(&T) -> K,
    start: impl Fn(&T) -> S,
    mut each: impl FnMut(&mut S, T) -> io::Result<()>,
    mut end: impl FnMut(S) -> io::Result<()>,
) -> io::Result<()> {
    let mut open: Option<(K, S)> = None;
    for fact in stream {
        let fact = fact?;
        let group = key(&fact);
        if open.as_ref().is_some_and(|(k, _)| *k != group)
            && let Some((_, summary)) = open.take()
        {
            end(summary)?;
        }
        let (_, summary) = open.get_or_insert_with(|| (group, start(&fact)));
        each(summary, fact)?;
    }
    if let Some((_, summary)) = open {
        end(summary)?;
    }
    Ok(())
}

/// One input's attempts under one idempotency key.
struct InputSummary {
    input: String,
    database: String,
    key: String,
    element: String,
    first_invoke: u64,
    first_at: OpRef,
    ok: Option<IdemFact>,
    unknown: bool,
    /// Whether an earlier attempt may have stored the outcome a replay returns.
    stored: bool,
}

/// One idempotency key's summary.
struct KeySummary {
    idempotency_key: String,
    inputs: Vec<InputSummary>,
    overflow: bool,
    found: Option<(Option<u64>, Option<String>, OpRef)>,
    lookups_disagree: Option<(OpRef, OpRef)>,
    not_found: Option<OpRef>,
}

fn idempotency(
    sorter: ExternalSorter<IdemFact>,
    elem: &mut ExternalSorter<ElemFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    let v = std::cell::RefCell::new(v);
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.idempotency_key.clone()),
        |f| KeySummary {
            idempotency_key: f.idempotency_key.clone(),
            inputs: Vec::new(),
            overflow: false,
            found: None,
            lookups_disagree: None,
            not_found: None,
        },
        |summary, fact| {
            let mut v = v.borrow_mut();
            if fact.lookup {
                attempt_lookup(summary, &fact);
                return Ok(());
            }
            let index = match summary.inputs.iter().position(|i| i.input == fact.input) {
                Some(index) => index,
                None if summary.inputs.len() < MAX_INPUTS => {
                    summary.inputs.push(InputSummary {
                        input: fact.input.clone(),
                        database: fact.database.clone(),
                        key: fact.key.clone(),
                        element: fact.element.clone(),
                        first_invoke: fact.invoke,
                        first_at: fact.at,
                        ok: None,
                        unknown: false,
                        stored: false,
                    });
                    summary.inputs.len() - 1
                }
                None => {
                    if !summary.overflow {
                        v.push(Violation::new(
                            V::MalformedHistory,
                            format!(
                                "idempotency key {} carries more than {MAX_INPUTS} inputs",
                                fact.idempotency_key
                            ),
                            &[fact.at],
                        ));
                    }
                    summary.overflow = true;
                    return Ok(());
                }
            };
            attempt(&mut summary.inputs[index], fact, meta, &mut v);
            Ok(())
        },
        |summary| settle_key(summary, elem, meta, &mut v.borrow_mut()),
    )
}

fn attempt_lookup(summary: &mut KeySummary, fact: &IdemFact) {
    if fact.result != ResultClass::Ok {
        summary.not_found.get_or_insert(fact.at);
        return;
    }
    match &summary.found {
        None => summary.found = Some((fact.sequence, fact.outcome.clone(), fact.at)),
        Some((sequence, outcome, at)) => {
            if (*sequence, outcome) != (fact.sequence, &fact.outcome) {
                summary.lookups_disagree.get_or_insert((*at, fact.at));
            }
        }
    }
}

/// Folds one attempt of one input: the replay flag, and one stored outcome.
fn attempt(input: &mut InputSummary, fact: IdemFact, meta: &Meta, v: &mut Violations) {
    match fact.result {
        ResultClass::Unknown => {
            input.unknown = true;
            input.stored = true;
        }
        ResultClass::Failed => {}
        ResultClass::Ok => {
            if fact.replayed && !input.stored {
                v.push(Violation::new(
                    V::ReplayFlagInconsistent,
                    format!(
                        "idempotency key {} reported a replay with no earlier attempt that \
                         could have stored it",
                        fact.idempotency_key
                    ),
                    &[fact.at],
                ));
            }
            input.stored = true;
            let Some(previous) = &input.ok else {
                input.ok = Some(fact);
                return;
            };
            if previous.sequence != fact.sequence || previous.incarnation != fact.incarnation {
                let lost = meta.excused(
                    &previous.database,
                    previous.incarnation.unwrap_or(0),
                    previous.sequence.unwrap_or(0),
                );
                if lost {
                    input.ok = Some(fact);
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
                return;
            }
            if !fact.replayed {
                v.push(Violation::new(
                    V::ReplayFlagInconsistent,
                    format!(
                        "idempotency key {} returned its stored outcome at {} without \
                         reporting a replay",
                        fact.idempotency_key,
                        fact.sequence.unwrap_or(0)
                    ),
                    &[previous.at, fact.at],
                ));
            }
            if previous.outcome != fact.outcome {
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
    }
}

/// Closes one idempotency key: the canonical input is the one that
/// committed, else the first submitted.
fn settle_key(
    summary: KeySummary,
    elem: &mut ExternalSorter<ElemFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    let name = &summary.idempotency_key;
    let committed: Vec<usize> = (0..summary.inputs.len())
        .filter(|&i| summary.inputs[i].ok.is_some())
        .collect();
    let canonical = committed.first().copied().unwrap_or(0);
    for &extra in committed.iter().skip(1) {
        v.push(Violation::new(
            V::IdempotencyInputNotRefused,
            format!(
                "idempotency key {name} accepted a different input instead of {}",
                idempotency_reuse_code()
            ),
            &[
                summary.inputs[canonical].first_at,
                summary.inputs[extra].first_at,
            ],
        ));
    }
    if let Some((first, second)) = summary.lookups_disagree {
        v.push(Violation::new(
            V::OutcomeLookupDisagrees,
            format!("idempotency key {name}: two lookups returned different outcomes"),
            &[first, second],
        ));
    }
    let Some(canonical_input) = summary.inputs.get(canonical) else {
        if let Some((_, _, at)) = summary.found {
            v.push(Violation::new(
                V::OutcomeLookupDisagrees,
                format!("idempotency key {name}: a lookup found an outcome no attempt submitted"),
                &[at],
            ));
        }
        return Ok(());
    };
    for (index, input) in summary.inputs.iter().enumerate() {
        if index == canonical {
            continue;
        }
        // A refused reuse is a failed write of its own element (a committed
        // one was reported above and is checked as committed).
        if input.element != canonical_input.element {
            push_write(elem, input, meta, None)?;
        }
    }
    let lookup = match (&canonical_input.ok, summary.found, summary.not_found) {
        (Some(ok), found, not_found) => {
            let excused = meta.excused(
                &ok.database,
                ok.incarnation.unwrap_or(0),
                ok.sequence.unwrap_or(0),
            );
            let disagrees = found
                .as_ref()
                .filter(|(sequence, outcome, _)| (*sequence, outcome) != (ok.sequence, &ok.outcome))
                .map(|(_, _, at)| *at)
                .or(not_found);
            if let Some(at) = disagrees
                && !excused
            {
                v.push(Violation::new(
                    V::OutcomeLookupDisagrees,
                    format!(
                        "idempotency key {name}: a lookup disagrees with the acknowledged outcome \
                         at {}",
                        ok.sequence.unwrap_or(0)
                    ),
                    &[ok.at, at],
                ));
            }
            None
        }
        (None, Some((_, _, at)), _) if !canonical_input.unknown => {
            v.push(Violation::new(
                V::OutcomeLookupDisagrees,
                format!("idempotency key {name}: a lookup found a failed write's outcome"),
                &[canonical_input.first_at, at],
            ));
            None
        }
        (None, found, not_found) if canonical_input.unknown => {
            if found.is_some() {
                Some(true)
            } else if not_found.is_some() {
                Some(false)
            } else {
                None
            }
        }
        _ => None,
    };
    push_write(elem, canonical_input, meta, lookup)
}

fn push_write(
    elem: &mut ExternalSorter<ElemFact>,
    input: &InputSummary,
    meta: &Meta,
    lookup: Option<bool>,
) -> io::Result<()> {
    let (status, excused, position, at) = match &input.ok {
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
        None if input.unknown => (Status::Unknown, false, None, input.first_at),
        None => (Status::Failed, false, None, input.first_at),
    };
    elem.push(ElemFact {
        database: input.database.clone(),
        element: input.element.clone(),
        payload: ElemPayload::Write {
            key: input.key.clone(),
            status,
            first_invoke: input.first_invoke,
            position,
            excused,
            lookup,
        },
        at,
    })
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

    /// An observation of `element` at `position`; one the order does not
    /// confirm is joined by element.
    fn observe(
        &mut self,
        entry: TailEntry,
        snapshot: u64,
        ret: u64,
        at: OpRef,
        elem: &mut ExternalSorter<ElemFact>,
    ) -> io::Result<()> {
        let matches = self
            .at_position(entry.position)
            .is_some_and(|(_, expected, _)| *expected == entry.element);
        if !matches {
            elem.push(ElemFact {
                database: self.database.clone(),
                element: entry.element,
                payload: ElemPayload::Observed {
                    key: self.key.clone(),
                    position: entry.position,
                    snapshot,
                    ret,
                },
                at,
            })?;
        }
        Ok(())
    }

    fn fact(
        &mut self,
        fact: PosFact,
        elem: &mut ExternalSorter<ElemFact>,
        meta: &Meta,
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
                let (snapshot, ret) = meta
                    .checkpoints
                    .get(&checkpoint)
                    .map_or((0, 0), |c| (c.applied, c.reached_ns));
                *self.counts.entry((checkpoint, node)).or_default() += 1;
                let entry = TailEntry {
                    position: fact.position,
                    element,
                };
                self.observe(entry, snapshot, ret, fact.at, elem)?;
            }
            PosPayload::Read {
                tail,
                snapshot,
                ret,
            } => {
                for entry in tail {
                    self.observe(entry, snapshot, ret, fact.at, elem)?;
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
            sweep.fact(fact, elem, meta, v)?;
        }
    }
    if let Some(done) = sweep.take() {
        done.finish(elem, v)?;
    }
    Ok(())
}

/// One write of an element, as the idempotency join resolved it.
struct WriteOf {
    key: String,
    status: Status,
    first_invoke: u64,
    position: Option<u64>,
    excused: bool,
    lookup: Option<bool>,
    at: OpRef,
}

/// One element's bounded summary.
struct ElementSummary {
    database: String,
    element: String,
    write: Option<WriteOf>,
    second_write: Option<OpRef>,
    finals: Vec<(String, u64, OpRef)>,
    observed: Option<(String, u64, OpRef)>,
    observations: Observations,
}

fn elements(
    sorter: ExternalSorter<ElemFact>,
    rt: &mut ExternalSorter<RtFact>,
    causal: &mut ExternalSorter<CausalFact>,
    seq: &mut ExternalSorter<SeqFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    let v = std::cell::RefCell::new(v);
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.element.clone()),
        |f| ElementSummary {
            database: f.database.clone(),
            element: f.element.clone(),
            write: None,
            second_write: None,
            finals: Vec::new(),
            observed: None,
            observations: Observations::default(),
        },
        |summary, fact| {
            match fact.payload {
                ElemPayload::Write {
                    key,
                    status,
                    first_invoke,
                    position,
                    excused,
                    lookup,
                } => {
                    if summary.write.is_some() {
                        summary.second_write.get_or_insert(fact.at);
                    } else {
                        summary.write = Some(WriteOf {
                            key,
                            status,
                            first_invoke,
                            position,
                            excused,
                            lookup,
                            at: fact.at,
                        });
                    }
                }
                ElemPayload::Final { key, position } => {
                    // Two suffice to report a duplicate.
                    if summary.finals.len() < 2 {
                        summary.finals.push((key, position, fact.at));
                    }
                }
                ElemPayload::Observed {
                    key,
                    position,
                    snapshot,
                    ret,
                } => {
                    summary.observations.add(snapshot, ret);
                    summary.observed.get_or_insert((key, position, fact.at));
                }
            }
            Ok(())
        },
        |summary| element(summary, rt, causal, seq, meta, &mut v.borrow_mut()),
    )
}

#[allow(clippy::too_many_lines, reason = "one element's invariants, in order")]
fn element(
    summary: ElementSummary,
    rt: &mut ExternalSorter<RtFact>,
    causal: &mut ExternalSorter<CausalFact>,
    seq: &mut ExternalSorter<SeqFact>,
    meta: &Meta,
    v: &mut Violations,
) -> io::Result<()> {
    let ElementSummary {
        database,
        element,
        write,
        second_write,
        finals,
        observed,
        observations,
    } = summary;
    let observed_at = observed.as_ref().map(|(_, _, at)| *at);
    let seen: Vec<OpRef> = finals
        .first()
        .map(|(_, _, at)| *at)
        .into_iter()
        .chain(observed_at)
        .collect();
    if let (Some(first), Some(second)) = (&write, second_write) {
        v.push(Violation::new(
            V::ElementReused,
            format!("element {element} was appended by two operations"),
            &[first.at, second],
        ));
    }
    if let [first, second, ..] = finals.as_slice() {
        v.push(Violation::new(
            V::DuplicateEffect,
            format!(
                "element {element} is in the order twice, at {} and {}",
                first.1, second.1
            ),
            &[first.2, second.2],
        ));
    }
    let Some(write) = write else {
        if !seen.is_empty() {
            v.push(Violation::new(
                V::PhantomWrite,
                format!("element {element} was read but no write recorded it"),
                &seen,
            ));
        }
        return Ok(());
    };
    let key = &write.key;
    // The element must live in the key its write named.
    let elsewhere = finals
        .iter()
        .map(|(k, _, at)| (k, *at))
        .chain(observed.as_ref().map(|(k, _, at)| (k, *at)))
        .find(|(k, _)| *k != key);
    if let Some((other, at)) = elsewhere {
        v.push(Violation::new(
            V::ElementInWrongKey,
            format!("append {element} to {key} appears in {other}"),
            &[write.at, at],
        ));
    }
    let final_position = finals.first().map(|(_, p, _)| *p);
    match (&write.status, final_position) {
        (Status::Failed, _) => {
            if !seen.is_empty() {
                let mut refs = vec![write.at];
                refs.extend(&seen);
                v.push(Violation::new(
                    V::FailedWriteVisible,
                    format!("failed append {element} to {key} is visible"),
                    &refs,
                ));
            }
            return Ok(());
        }
        (Status::Ok { sequence, .. }, None) => {
            if !write.excused {
                v.push(Violation::new(
                    V::LostAcknowledgedWrite,
                    format!(
                        "acknowledged append {element} to {key} at sequence {sequence} is not \
                         in the final log"
                    ),
                    &[write.at],
                ));
            }
            return Ok(());
        }
        (Status::Unknown, None) => {
            let vanished = observed.is_some()
                && !meta.unknown_excused(&database, write.first_invoke, &observations);
            if vanished || write.lookup == Some(true) {
                let mut refs = vec![write.at];
                refs.extend(observed_at);
                v.push(Violation::new(
                    V::UnstableUnknownWrite,
                    format!(
                        "unknown append {element} to {key} was {} and then vanished",
                        if vanished {
                            "read"
                        } else {
                            "found by its lookup"
                        }
                    ),
                    &refs,
                ));
            }
            return Ok(());
        }
        (Status::Unknown, Some(_)) if write.lookup == Some(false) => {
            v.push(Violation::new(
                V::OutcomeLookupDisagrees,
                format!("unknown append {element} to {key} committed but its lookup found nothing"),
                &[write.at],
            ));
        }
        _ => {}
    }
    let Some(final_position) = final_position else {
        return Ok(());
    };
    let final_at = finals[0].2;
    if let Some((k, p, at)) = &observed
        && k == key
    {
        v.push(Violation::new(
            V::NonPrefixRead,
            format!(
                "element {element} of {key} was read at position {p}; the order has it at \
                 {final_position}"
            ),
            &[*at, final_at],
        ));
    }
    if let Some(p) = write.position
        && p != final_position
    {
        v.push(Violation::new(
            V::NonPrefixRead,
            format!(
                "append {element} of {key} was acknowledged at position {p}; the order has it \
                 at {final_position}"
            ),
            &[write.at, final_at],
        ));
    }
    // A write in the final log survives every promotion.
    let (lineage, ret) = match write.status {
        Status::Ok { ret, .. } => (meta.lineage(&database, ret), Some(ret)),
        _ => (meta.lineage(&database, write.first_invoke), None),
    };
    let rt_fact = |scope: &str, time, phase, version| RtFact {
        database: database.clone(),
        scope: scope.to_owned(),
        lineage,
        time,
        phase,
        version,
        write: true,
        survives: true,
        counts: true,
        at: write.at,
    };
    rt.push(rt_fact(key, write.first_invoke, 0, final_position))?;
    if let (Status::Ok { sequence, .. }, Some(ret)) = (&write.status, ret) {
        rt.push(rt_fact(key, ret, 1, final_position))?;
        rt.push(rt_fact("", write.first_invoke, 0, *sequence))?;
        rt.push(rt_fact("", ret, 1, *sequence))?;
        causal.push(CausalFact {
            database: database.clone(),
            key: key.clone(),
            lineage,
            sequence: *sequence,
            phase: 0,
            value: final_position,
            survives: true,
            at: write.at,
        })?;
        seq.push(SeqFact {
            database,
            lineage,
            sequence: *sequence,
            element,
            at: write.at,
        })?;
    }
    Ok(())
}

/// Highest contributions per lineage, carrying surviving writes forward.
#[derive(Default)]
struct Lineages {
    lineage: u32,
    highest: Option<(u64, bool, OpRef)>,
    carried: Option<(u64, OpRef)>,
}

impl Lineages {
    fn enter(&mut self, lineage: u32) {
        if lineage != self.lineage {
            self.lineage = lineage;
            self.highest = self.carried.map(|(v, at)| (v, true, at));
        }
    }

    fn contribute(&mut self, version: u64, write: bool, survives: bool, at: OpRef) {
        if self.highest.is_none_or(|(h, _, _)| version > h) {
            self.highest = Some((version, write, at));
        }
        self.carry(version, survives, at);
    }

    /// Carries a surviving version into later lineages only.
    fn carry(&mut self, version: u64, survives: bool, at: OpRef) {
        if survives && self.carried.is_none_or(|(c, _)| version > c) {
            self.carried = Some((version, at));
        }
    }
}

fn real_time(sorter: ExternalSorter<RtFact>, v: &mut Violations) -> io::Result<()> {
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.scope.clone()),
        |f| (f.scope.is_empty(), Lineages::default()),
        |(global, lineages), fact| {
            lineages.enter(fact.lineage);
            if fact.phase == 1 {
                if fact.counts {
                    lineages.contribute(fact.version, fact.write, fact.survives, fact.at);
                } else {
                    lineages.carry(fact.version, fact.survives, fact.at);
                }
                return Ok(());
            }
            let Some((h, by_write, h_at)) = lineages.highest else {
                return Ok(());
            };
            let violated = if fact.write {
                fact.version <= h
            } else {
                fact.version < h
            };
            if !violated {
                return Ok(());
            }
            let (class, detail) = match (*global, fact.write, by_write) {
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
            Ok(())
        },
        |_| Ok(()),
    )
}

fn causal(sorter: ExternalSorter<CausalFact>, v: &mut Violations) -> io::Result<()> {
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.key.clone()),
        |_| Lineages::default(),
        |lineages, fact| {
            lineages.enter(fact.lineage);
            if fact.phase == 0 {
                lineages.contribute(fact.value, true, true, fact.at);
                return Ok(());
            }
            let Some((h, _, h_at)) = lineages.highest else {
                return Ok(());
            };
            if fact.survives {
                lineages.carry(fact.value, true, fact.at);
            }
            if fact.value >= h {
                return Ok(());
            }
            let (class, what) = if fact.phase == 1 {
                (V::CausalReadMissingWrite, "a causal read with token")
            } else {
                (V::ReadSnapshotInconsistent, "a read at snapshot")
            };
            v.push(Violation::new(
                class,
                format!(
                    "{}: {what} {} has length {} below position {h}",
                    fact.key, fact.sequence, fact.value
                ),
                &[h_at, fact.at],
            ));
            Ok(())
        },
        |_| Ok(()),
    )
}

fn sequences(sorter: ExternalSorter<SeqFact>, v: &mut Violations) -> io::Result<()> {
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.lineage, f.sequence),
        |_| None::<SeqFact>,
        |first, fact| {
            match first {
                None => *first = Some(fact),
                Some(first) if first.element != fact.element => {
                    v.push(Violation::new(
                        V::CommitSequenceReused,
                        format!(
                            "elements {} and {} share commit sequence {}",
                            first.element, fact.element, fact.sequence
                        ),
                        &[first.at, fact.at],
                    ));
                }
                Some(_) => {}
            }
            Ok(())
        },
        |_| Ok(()),
    )
}

/// One event's bounded summary: its intent, each consumer's effect count,
/// and the checkpoints whose outbox holds it.
struct EventSummary {
    database: String,
    event: String,
    intent: Option<(u64, OpRef)>,
    effects: BTreeMap<String, (u32, OpRef)>,
    outbox: BTreeMap<String, OpRef>,
}

fn events(sorter: ExternalSorter<EventFact>, meta: &Meta, v: &mut Violations) -> io::Result<()> {
    let v = std::cell::RefCell::new(v);
    fold(
        sorter.finish()?,
        |f| (f.database.clone(), f.event_id.clone()),
        |f| EventSummary {
            database: f.database.clone(),
            event: f.event_id.clone(),
            intent: None,
            effects: BTreeMap::new(),
            outbox: BTreeMap::new(),
        },
        |summary, fact| {
            match fact.payload {
                EventPayload::Intent { sequence } => {
                    if let Some((previous, at)) = summary.intent
                        && previous != sequence
                    {
                        v.borrow_mut().push(Violation::new(
                            V::MalformedHistory,
                            format!(
                                "event {} is exported at two commit sequences",
                                summary.event
                            ),
                            &[at, fact.at],
                        ));
                    }
                    summary.intent.get_or_insert((sequence, fact.at));
                }
                EventPayload::Effect { consumer } => {
                    summary.effects.entry(consumer).or_insert((0, fact.at)).0 += 1;
                }
                EventPayload::Outbox { checkpoint } => {
                    summary.outbox.insert(checkpoint, fact.at);
                }
            }
            Ok(())
        },
        |summary| {
            event(&summary, meta, &mut v.borrow_mut());
            Ok(())
        },
    )
}

fn event(summary: &EventSummary, meta: &Meta, v: &mut Violations) {
    let EventSummary {
        database,
        event,
        intent,
        effects,
        outbox,
    } = summary;
    let Some((sequence, intent_at)) = *intent else {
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
        return;
    };
    let drained = meta
        .final_checkpoint
        .get(database)
        .and_then(|id| meta.checkpoints.get(id))
        .is_some_and(|c| sequence <= c.applied);
    for consumer in meta.consumers.get(database).into_iter().flatten() {
        let count = effects.get(consumer).map_or(0, |(n, _)| *n);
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
}
