//! A clean synthetic campaign history and the edits that plant one defect.
//!
//! The history covers every record kind: appends on the primary (one
//! failed, one unknown then recovered by a retry inside a restart fault),
//! linearizable, causal, and available reads, a one-primary probe round, a
//! successor contract version, consumers, outbox, a saga and its
//! conservation law, an ANN sample, a retention refusal outside its hold
//! budget, a prune, profile declarations, a profile B fence and accepted-loss
//! promotion, a same-key outcome lookup, and a final quiescent checkpoint
//! with every node's full logs.

use riffdb_testkit_server::history::Config;
use riffdb_testkit_server::history::record::*;
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};

pub(crate) const MS: u64 = 1_000_000;
pub(crate) const S: u64 = 1_000 * MS;
const T0: u64 = 10_000 * S;

/// The checker configuration with the run manifest's profile binding for
/// every database the synthetic histories use.
pub(crate) fn config() -> Config {
    Config::default()
        .with_profile("default", Profile::A)
        .with_profile("b", Profile::B)
        .with_profile("selftest", Profile::A)
}

/// A time `ms` milliseconds into the run.
pub(crate) const fn t(ms: u64) -> u64 {
    T0 + ms * MS
}

/// A stable 64-hex digest standing in for SHA-256 of `tag`.
pub(crate) fn digest(tag: &str) -> String {
    let mut a: u64 = 0xcbf2_9ce4_8422_2325;
    let mut b: u64 = 0x8422_2325_cbf2_9ce4;
    for byte in tag.bytes() {
        a = (a ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        b = (b ^ u64::from(byte))
            .wrapping_mul(0x0000_0100_0000_01b3)
            .rotate_left(7);
    }
    format!(
        "{a:016x}{b:016x}{:016x}{:016x}",
        a.rotate_left(13),
        b.rotate_left(29)
    )
}

pub(crate) struct Worker {
    pub(crate) name: &'static str,
    pub(crate) language: Language,
    pub(crate) records: Vec<Record>,
}

pub(crate) struct History {
    pub(crate) workers: Vec<Worker>,
}

pub(crate) struct Ok {
    pub(crate) op: &'static str,
    pub(crate) database: &'static str,
    pub(crate) node: &'static str,
    pub(crate) key: &'static str,
    pub(crate) element: &'static str,
    pub(crate) sequence: u64,
    pub(crate) incarnation: u64,
    pub(crate) position: u64,
    pub(crate) version: u64,
    pub(crate) invoke: u64,
    pub(crate) ret: u64,
}

pub(crate) fn ok(w: Ok) -> Record {
    Record::Write(Write {
        op: w.op.into(),
        attempt: 0,
        invoke_ns: t(w.invoke),
        return_ns: t(w.ret),
        node: w.node.into(),
        database: w.database.into(),
        key: w.key.into(),
        element: w.element.into(),
        idempotency_key: format!("idem-{}", w.element),
        input_digest: digest(&format!("input-{}", w.element)),
        result: ResultClass::Ok,
        error: None,
        commit_sequence: Some(w.sequence),
        incarnation: Some(w.incarnation),
        contract_version: Some(w.version),
        replayed: false,
        outcome_digest: Some(digest(&format!("outcome-{}", w.element))),
        position: Some(w.position),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn failed(
    op: &str,
    attempt: u8,
    key: &str,
    element: &str,
    result: ResultClass,
    code: &str,
    invoke: u64,
    ret: u64,
) -> Record {
    Record::Write(Write {
        op: op.into(),
        attempt,
        invoke_ns: t(invoke),
        return_ns: t(ret),
        node: "primary".into(),
        database: "default".into(),
        key: key.into(),
        element: element.into(),
        idempotency_key: format!("idem-{element}"),
        input_digest: digest(&format!("input-{element}")),
        result,
        error: Some(code.into()),
        commit_sequence: None,
        incarnation: None,
        contract_version: None,
        replayed: false,
        outcome_digest: None,
        position: None,
    })
}

pub(crate) struct Rd {
    pub(crate) op: &'static str,
    pub(crate) node: &'static str,
    pub(crate) key: &'static str,
    pub(crate) policy: ReadPolicy,
    pub(crate) token: Option<u64>,
    pub(crate) snapshot: u64,
    pub(crate) tail: &'static [(u64, &'static str)],
    pub(crate) length: u64,
    pub(crate) version: u64,
    pub(crate) invoke: u64,
    pub(crate) ret: u64,
}

pub(crate) fn read(r: Rd) -> Record {
    Record::Read(Read {
        op: r.op.into(),
        attempt: 0,
        invoke_ns: t(r.invoke),
        return_ns: t(r.ret),
        node: r.node.into(),
        database: "default".into(),
        key: r.key.into(),
        policy: r.policy,
        token_sequence: r.token,
        result: ResultClass::Ok,
        error: None,
        snapshot: Some(r.snapshot),
        contract_version: Some(r.version),
        length: Some(r.length),
        window: 256,
        tail: r
            .tail
            .iter()
            .map(|(position, element)| TailEntry {
                position: *position,
                element: (*element).into(),
            })
            .collect(),
    })
}

pub(crate) fn log(
    checkpoint: &str,
    database: &str,
    node: &str,
    key: &str,
    elements: &[&str],
) -> Record {
    Record::Log(LogChunk {
        checkpoint: checkpoint.into(),
        node: node.into(),
        database: database.into(),
        key: key.into(),
        offset: 0,
        length: elements.len() as u64,
        elements: elements.iter().map(|e| (*e).into()).collect(),
    })
}

pub(crate) fn checkpoint(
    id: &str,
    database: &str,
    nodes: &[&str],
    applied: u64,
    started: u64,
    reached: u64,
) -> Record {
    Record::Checkpoint(Checkpoint {
        id: id.into(),
        database: database.into(),
        started_ns: t(started),
        reached_ns: t(reached),
        bound_ns: 60 * S,
        final_checkpoint: true,
        nodes: nodes
            .iter()
            .map(|node| CheckpointNode {
                node: (*node).into(),
                applied_sequence: applied,
                content_digest: format!("content-{database}-{applied}"),
                projections: vec![ProjectionDigest {
                    name: "groups".into(),
                    digest: "groups-1".into(),
                    recomputed_digest: "groups-1".into(),
                }],
            })
            .collect(),
    })
}

use ReadPolicy::{Available, Causal, Primary};

/// The clean history.
pub(crate) fn clean() -> History {
    let primary = |op, key, element, sequence, position, version, invoke, ret| {
        ok(Ok {
            op,
            database: "default",
            node: "primary",
            key,
            element,
            sequence,
            incarnation: 1,
            position,
            version,
            invoke,
            ret,
        })
    };
    let mut retry = primary("w5", "k2", "e5", 13, 2, 1, 1200, 1300);
    if let Record::Write(w) = &mut retry {
        w.attempt = 1;
        w.replayed = true;
    }
    let rust = vec![
        primary("w1", "k1", "e1", 10, 1, 1, 100, 110),
        primary("w2", "k1", "e2", 11, 2, 1, 200, 210),
        primary("w3", "k2", "e3", 12, 1, 1, 300, 310),
        failed(
            "w4",
            0,
            "k1",
            "e4",
            ResultClass::Failed,
            "RDB-INPUT-0101",
            400,
            405,
        ),
        read(Rd {
            op: "r1",
            node: "primary",
            key: "k1",
            policy: Primary,
            token: None,
            snapshot: 12,
            tail: &[(1, "e1"), (2, "e2")],
            length: 2,
            version: 1,
            invoke: 500,
            ret: 505,
        }),
        failed(
            "w5",
            0,
            "k2",
            "e5",
            ResultClass::Unknown,
            "RDB-UNCERTAIN-0101",
            990,
            1100,
        ),
        retry,
        read(Rd {
            op: "r4",
            node: "primary",
            key: "k1",
            policy: Primary,
            token: None,
            snapshot: 13,
            tail: &[(1, "e1"), (2, "e2")],
            length: 2,
            version: 2,
            invoke: 5100,
            ret: 5110,
        }),
        primary("w6", "k1", "e6", 14, 3, 2, 5200, 5210),
    ];
    let go = vec![
        read(Rd {
            op: "r2",
            node: "follower",
            key: "k1",
            policy: Causal,
            token: Some(11),
            snapshot: 11,
            tail: &[(1, "e1"), (2, "e2")],
            length: 2,
            version: 1,
            invoke: 600,
            ret: 610,
        }),
        read(Rd {
            op: "r3",
            node: "follower",
            key: "k1",
            policy: Available,
            token: None,
            snapshot: 10,
            tail: &[(1, "e1")],
            length: 1,
            version: 1,
            invoke: 700,
            ret: 705,
        }),
    ];
    let b = |op, node, element, sequence, incarnation, position, invoke, ret| {
        ok(Ok {
            op,
            database: "b",
            node,
            key: "kb",
            element,
            sequence,
            incarnation,
            position,
            version: 1,
            invoke,
            ret,
        })
    };
    let profile_b = vec![
        b("wb1", "b-primary", "eb1", 5, 1, 1, 3000, 3010),
        b("wb2", "b-primary", "eb2", 6, 1, 2, 3100, 3110),
        Record::Fence(Fence {
            database: "b".into(),
            fenced_incarnation: 1,
            follower_frontier: 5,
            primary_head: 6,
            observed_ns: t(3200),
        }),
        Record::Promotion(Promotion {
            database: "b".into(),
            new_incarnation: 2,
            applied_sequence: 5,
            rpo_sequences: 1,
            observed_ns: t(3300),
        }),
        b("wb3", "b-follower", "eb3", 6, 2, 2, 3400, 3410),
    ];
    let consumer = vec![
        Record::Effect(Effect {
            database: "default".into(),
            consumer: "c1".into(),
            event_id: "ev1".into(),
            at_ns: t(1400),
        }),
        Record::Effect(Effect {
            database: "default".into(),
            consumer: "c1".into(),
            event_id: "ev2".into(),
            at_ns: t(1410),
        }),
        Record::ConsumerPosition(ConsumerPosition {
            database: "default".into(),
            consumer: "c1".into(),
            node: "primary".into(),
            position: 1,
            at_ns: t(1420),
        }),
        Record::ConsumerPosition(ConsumerPosition {
            database: "default".into(),
            consumer: "c1".into(),
            node: "primary".into(),
            position: 2,
            at_ns: t(1430),
        }),
    ];
    let mut orchestrator = vec![
        Record::Profile(DatabaseProfile {
            database: "default".into(),
            profile: Profile::A,
        }),
        Record::Profile(DatabaseProfile {
            database: "b".into(),
            profile: Profile::B,
        }),
        Record::Consumers(Consumers {
            database: "default".into(),
            names: vec!["c1".into()],
        }),
        Record::Probe(Probe {
            round: 1,
            node: "primary".into(),
            database: "default".into(),
            invoke_ns: t(800),
            return_ns: t(805),
            accepted: true,
            incarnation: Some(1),
            error: None,
        }),
        Record::Probe(Probe {
            round: 1,
            node: "follower".into(),
            database: "default".into(),
            invoke_ns: t(800),
            return_ns: t(806),
            accepted: false,
            incarnation: None,
            error: Some("RDB-REP-0101".into()),
        }),
        Record::Fault(Fault {
            id: "f-restart".into(),
            class: FaultClass::Restart,
            injected_ns: t(1000),
        }),
        Record::Recovered(Recovered {
            id: "f-restart".into(),
            recovered_ns: t(1500),
        }),
        Record::Fault(Fault {
            id: "f-prune".into(),
            class: FaultClass::Prune,
            injected_ns: t(2000),
        }),
        Record::Recovered(Recovered {
            id: "f-prune".into(),
            recovered_ns: t(2100),
        }),
        Record::ProjectionStatus(ProjectionStatus {
            database: "default".into(),
            node: "follower".into(),
            projection: "groups".into(),
            lifecycle: "ready".into(),
            failure: None,
            at_ns: t(2200),
        }),
        Record::ReplicationRefusal(ReplicationRefusal {
            database: "default".into(),
            follower: "follower".into(),
            reason: "history_pruned".into(),
            registered: true,
            lag_sequences: 500,
            hold_budget_sequences: 100,
            at_ns: t(2300),
        }),
        Record::Saga(Saga {
            database: "default".into(),
            saga_id: "s1".into(),
            state: "completed".into(),
            uncompensated_steps: None,
            at_ns: t(2400),
        }),
        Record::Saga(Saga {
            database: "default".into(),
            saga_id: "s2".into(),
            state: "abandoned".into(),
            uncompensated_steps: Some(vec!["capture".into()]),
            at_ns: t(2410),
        }),
        Record::Migration(Migration {
            database: "default".into(),
            contract_version: 2,
            prepared_ns: t(5000),
        }),
        checkpoint(
            "cp-final",
            "default",
            &["primary", "follower"],
            14,
            6000,
            6100,
        ),
    ];
    for node in ["primary", "follower"] {
        orchestrator.push(log("cp-final", "default", node, "k1", &["e1", "e2", "e6"]));
        orchestrator.push(log("cp-final", "default", node, "k2", &["e3", "e5"]));
    }
    orchestrator.extend([
        Record::EventIntent(EventIntent {
            database: "default".into(),
            event_id: "ev1".into(),
            commit_sequence: 10,
        }),
        Record::EventIntent(EventIntent {
            database: "default".into(),
            event_id: "ev2".into(),
            commit_sequence: 12,
        }),
        Record::Outbox(OutboxChunk {
            checkpoint: "cp-final".into(),
            database: "default".into(),
            event_ids: vec!["ev1".into(), "ev2".into()],
        }),
        Record::Conservation(Conservation {
            database: "default".into(),
            law: "stock".into(),
            checkpoint: "cp-final".into(),
            expected: 100,
            observed: 100,
        }),
        Record::Ann(Ann {
            database: "default".into(),
            query: "q1".into(),
            node: "follower".into(),
            organization: "o1".into(),
            checkpoint: "cp-final".into(),
            recall_target_bps: 9000,
            results: vec![
                AnnHit {
                    id: "a".into(),
                    organization: "o1".into(),
                },
                AnnHit {
                    id: "b".into(),
                    organization: "o1".into(),
                },
            ],
            exact: vec!["a".into(), "b".into()],
        }),
        checkpoint("cp-b", "b", &["b-follower"], 6, 6200, 6300),
        log("cp-b", "b", "b-follower", "kb", &["eb1", "eb3"]),
        // The unknown-then-retried append's same-key lookup agrees.
        Record::Lookup(Lookup {
            node: "primary".into(),
            database: "default".into(),
            idempotency_key: "idem-e5".into(),
            invoke_ns: t(6400),
            return_ns: t(6410),
            found: true,
            commit_sequence: Some(13),
            outcome_digest: Some(digest("outcome-e5")),
        }),
    ]);
    History {
        workers: vec![
            Worker {
                name: "rust-1",
                language: Language::Rust,
                records: rust,
            },
            Worker {
                name: "go-1",
                language: Language::Go,
                records: go,
            },
            Worker {
                name: "rust-b",
                language: Language::Rust,
                records: profile_b,
            },
            Worker {
                name: "python-consumer",
                language: Language::Python,
                records: consumer,
            },
            Worker {
                name: "orchestrator",
                language: Language::Rust,
                records: orchestrator,
            },
        ],
    }
}

impl History {
    pub(crate) fn worker(&mut self, name: &str) -> &mut Vec<Record> {
        &mut self
            .workers
            .iter_mut()
            .find(|w| w.name == name)
            .expect("a worker of the clean history")
            .records
    }

    /// The first write or read of logical operation `op` (attempt 0 first).
    pub(crate) fn op(&mut self, op: &str) -> &mut Record {
        self.workers
            .iter_mut()
            .flat_map(|w| w.records.iter_mut())
            .find(|r| match r {
                Record::Write(w) => w.op == op,
                Record::Read(r) => r.op == op,
                _ => false,
            })
            .expect("an operation of the clean history")
    }

    pub(crate) fn write_mut(&mut self, op: &str) -> &mut Write {
        match self.op(op) {
            Record::Write(w) => w,
            _ => panic!("{op} is not a write"),
        }
    }

    pub(crate) fn read_mut(&mut self, op: &str) -> &mut Read {
        match self.op(op) {
            Record::Read(r) => r,
            _ => panic!("{op} is not a read"),
        }
    }

    /// Writes one file per worker, each in order time (records without a
    /// time stay after the record they follow).
    pub(crate) fn write(&self, dir: &Path) -> Vec<PathBuf> {
        self.workers
            .iter()
            .map(|worker| {
                let path = dir.join(format!("{}.history.jsonl", worker.name));
                let mut out = BufWriter::new(File::create(&path).unwrap());
                let header = Record::Header(Header {
                    schema: HISTORY_SCHEMA.into(),
                    worker: worker.name.into(),
                    language: worker.language,
                    clock: HISTORY_CLOCK.into(),
                    anchor: ClockAnchor {
                        monotonic_ns: 1,
                        unix_ns: 1_800_000_000_000_000_000,
                    },
                });
                let mut effective = 0;
                let mut ordered: Vec<(u64, usize, &Record)> = worker
                    .records
                    .iter()
                    .enumerate()
                    .map(|(index, record)| {
                        effective = record.order_ns().unwrap_or(effective);
                        (effective, index, record)
                    })
                    .collect();
                ordered.sort_by_key(|(time, index, _)| (*time, *index));
                for record in std::iter::once(&header).chain(ordered.iter().map(|(_, _, r)| *r)) {
                    serde_json::to_writer(&mut out, record).unwrap();
                    out.write_all(b"\n").unwrap();
                }
                out.flush().unwrap();
                path
            })
            .collect()
    }
}
