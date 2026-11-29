//! Counterexample histories from the WP-972 adversarial review: each must
//! fail with its named class, and each correct profile B or retry history
//! must pass both modes.
//!
//! Classes are compared by their serialized names so a class the oracle does
//! not know yet is simply undetected.

use super::support::{self, History, Rd, clean, digest, read, t};
use super::{final_logs, run};
use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::history::Report;
use riffdb_testkit_server::history::record::*;

fn has(report: &Report, class: &str) -> bool {
    report
        .counts
        .keys()
        .any(|known| serde_json::to_value(known).unwrap() == class)
}

fn ok_write(
    op: &str,
    key: &str,
    element: &str,
    seq: u64,
    pos: u64,
    invoke: u64,
    ret: u64,
) -> Record {
    let mut record = support::ok(support::Ok {
        op: "placeholder",
        database: "default",
        node: "primary",
        key: "placeholder",
        element: "placeholder",
        sequence: seq,
        incarnation: 1,
        position: pos,
        version: 2,
        invoke,
        ret,
    });
    if let Record::Write(w) = &mut record {
        w.op = op.into();
        w.key = key.into();
        w.element = element.into();
        w.idempotency_key = format!("idem-{element}");
        w.input_digest = digest(&format!("input-{element}"));
        w.outcome_digest = Some(digest(&format!("outcome-{element}")));
    }
    record
}

fn unknown_write(
    database: &str,
    node: &str,
    key: &str,
    element: &str,
    code: &str,
    invoke: u64,
    ret: u64,
) -> Record {
    let mut record = support::failed(
        "placeholder",
        0,
        key,
        element,
        ResultClass::Unknown,
        code,
        invoke,
        ret,
    );
    if let Record::Write(w) = &mut record {
        w.op = format!("op-{element}");
        w.database = database.into();
        w.node = node.into();
    }
    record
}

fn b_read(
    op: &'static str,
    node: &'static str,
    snapshot: u64,
    tail: &'static [(u64, &'static str)],
    invoke: u64,
    ret: u64,
) -> Record {
    let mut record = read(Rd {
        op,
        node,
        key: "kb",
        policy: ReadPolicy::Primary,
        token: None,
        snapshot,
        tail,
        length: tail.len() as u64,
        version: 1,
        invoke,
        ret,
    });
    if let Record::Read(r) = &mut record {
        r.database = "b".into();
    }
    record
}

/// A primary-policy read of `key` in profile B's database.
fn b_key_read(
    op: &'static str,
    node: &'static str,
    key: &'static str,
    snapshot: u64,
    tail: &'static [(u64, &'static str)],
    invoke: u64,
    ret: u64,
) -> Record {
    let mut record = b_read(op, node, snapshot, tail, invoke, ret);
    if let Record::Read(r) = &mut record {
        r.key = key.into();
    }
    record
}

/// The history declares the profile A database as profile B, and a fence
/// and promotion there claim to accept the loss of e6.
fn lying_profile(h: &mut History) {
    for record in h.worker("orchestrator") {
        if let Record::Profile(p) = record
            && p.database == "default"
        {
            p.profile = Profile::B;
        }
    }
    final_logs(h, "k1", &["e1", "e2"]);
    h.worker("orchestrator")
        .push(fence("default", 1, 13, 14, 5900));
    h.worker("orchestrator").push(Record::Promotion(Promotion {
        database: "default".into(),
        new_incarnation: 2,
        applied_sequence: 13,
        rpo_sequences: 1,
        observed_ns: t(5950),
    }));
}

struct Counterexample {
    name: &'static str,
    class: &'static str,
    complete: bool,
    continuous: bool,
    plant: fn(&mut History),
}

fn counterexamples() -> Vec<Counterexample> {
    vec![
        Counterexample {
            name: "writes applied to each other's key on every node",
            class: "element_in_wrong_key",
            complete: true,
            continuous: false,
            plant: |h| {
                h.worker("rust-1")
                    .push(ok_write("wx", "k3", "ex", 20, 1, 5300, 5310));
                h.worker("rust-1")
                    .push(ok_write("wy", "k4", "ey", 21, 1, 5300, 5311));
                for node in ["primary", "follower"] {
                    h.worker("orchestrator").push(support::log(
                        "cp-final",
                        "default",
                        node,
                        "k3",
                        &["ey"],
                    ));
                    h.worker("orchestrator").push(support::log(
                        "cp-final",
                        "default",
                        node,
                        "k4",
                        &["ex"],
                    ));
                }
            },
        },
        Counterexample {
            name: "a fence without a promotion excuses no loss",
            class: "lost_acknowledged_write",
            complete: true,
            continuous: false,
            plant: |h| {
                final_logs(h, "k1", &["e1", "e2"]);
                h.worker("orchestrator")
                    .push(fence("default", 1, 0, 1000, 5900));
            },
        },
        Counterexample {
            name: "a profile A fence and promotion excuse no quorum-acknowledged write",
            class: "lost_acknowledged_write",
            complete: true,
            continuous: false,
            plant: |h| {
                final_logs(h, "k1", &["e1", "e2"]);
                h.worker("orchestrator")
                    .push(fence("default", 1, 13, 14, 5900));
                h.worker("orchestrator").push(Record::Promotion(Promotion {
                    database: "default".into(),
                    new_incarnation: 2,
                    applied_sequence: 13,
                    rpo_sequences: 1,
                    observed_ns: t(5950),
                }));
            },
        },
        Counterexample {
            name: "an outcome lookup finds a failed write's outcome",
            class: "outcome_lookup_disagrees",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("orchestrator").push(Record::Lookup(Lookup {
                    node: "primary".into(),
                    database: "default".into(),
                    idempotency_key: "idem-e4".into(),
                    invoke_ns: t(5950),
                    return_ns: t(5960),
                    found: true,
                    commit_sequence: Some(15),
                    outcome_digest: Some(digest("outcome-e4")),
                }));
            },
        },
        Counterexample {
            name: "an outcome lookup returns another outcome than the acknowledged one",
            class: "outcome_lookup_disagrees",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("orchestrator").push(Record::Lookup(Lookup {
                    node: "primary".into(),
                    database: "default".into(),
                    idempotency_key: "idem-e3".into(),
                    invoke_ns: t(5950),
                    return_ns: t(5960),
                    found: true,
                    commit_sequence: Some(12),
                    outcome_digest: Some(digest("outcome-other")),
                }));
            },
        },
        Counterexample {
            name: "an unknown write seen at or below the frontier must survive the fence",
            class: "unstable_unknown_write",
            complete: true,
            continuous: false,
            plant: |h| {
                let b = h.worker("rust-b");
                b.insert(
                    0,
                    unknown_write(
                        "b",
                        "b-primary",
                        "kb2",
                        "ebu",
                        "RDB-UNCERTAIN-0101",
                        2000,
                        2010,
                    ),
                );
                b.insert(
                    1,
                    Record::Read(Read {
                        op: "rbu".into(),
                        attempt: 0,
                        invoke_ns: t(2050),
                        return_ns: t(2060),
                        node: "b-follower".into(),
                        database: "b".into(),
                        key: "kb2".into(),
                        policy: ReadPolicy::Available,
                        token_sequence: None,
                        result: ResultClass::Ok,
                        error: None,
                        snapshot: Some(3),
                        contract_version: Some(1),
                        length: Some(1),
                        window: 256,
                        tail: vec![TailEntry {
                            position: 1,
                            element: "ebu".into(),
                        }],
                    }),
                );
                h.worker("orchestrator")
                    .push(support::log("cp-b", "b", "b-follower", "kb2", &[]));
            },
        },
        Counterexample {
            name: "two primaries after 5000 rounds of probes on two databases",
            class: "two_primaries",
            complete: true,
            continuous: true,
            plant: |h| {
                let mut probes = Vec::new();
                for round in 1..=5001u64 {
                    for database in ["a", "z"] {
                        let at = 10_000 + round * 1000;
                        probes.push(probe(database, "n1", round, at, 5_000));
                    }
                }
                let at = 10_000 + 5001 * 1000;
                probes.push(probe("a", "n2", 5001, at, 6_000));
                h.workers.push(support::Worker {
                    name: "prober",
                    language: Language::Rust,
                    records: probes,
                });
            },
        },
        Counterexample {
            name: "an unknown write timing out after 130 s is a sample out of range",
            class: "latency_sample_out_of_range",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-1").push(unknown_write(
                    "default",
                    "primary",
                    "k9",
                    "et0",
                    "RDB-UNCERTAIN-0101",
                    7000,
                    7000 + 130_000,
                ));
            },
        },
        Counterexample {
            name: "slow failed writes count toward a fault-free window's p99",
            class: "fault_free_latency_above_ceiling",
            complete: true,
            continuous: true,
            plant: |h| {
                for i in 0..5u64 {
                    let element: &'static str = ["ed0", "ed1", "ed2", "ed3", "ed4"][i as usize];
                    h.worker("rust-1").push(support::failed(
                        "wd",
                        0,
                        "k9",
                        element,
                        ResultClass::Failed,
                        "RDB-COMMAND-0102",
                        400_000 + i,
                        430_000 + i,
                    ));
                }
                for record in h.worker("rust-1") {
                    if let Record::Write(w) = record
                        && w.op == "wd"
                    {
                        w.op = format!("wd-{}", w.element);
                    }
                }
            },
        },
        Counterexample {
            name: "a storage error in a fault-free window is unexpected",
            class: "unexpected_error",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-1").push(support::failed(
                    "ws",
                    0,
                    "k9",
                    "es",
                    ResultClass::Failed,
                    "RDB-STORAGE-0101",
                    400_000,
                    400_010,
                ));
            },
        },
        Counterexample {
            name: "profile B: the new primary misses a write below the frontier",
            class: "stale_read",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-b")
                    .push(b_read("rb2", "b-follower", 5, &[], 3350, 3360));
            },
        },
        Counterexample {
            name: "profile A: a primary read after a promotion misses an acknowledged write",
            class: "stale_read",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("orchestrator").push(Record::Promotion(Promotion {
                    database: "default".into(),
                    new_incarnation: 2,
                    applied_sequence: 14,
                    rpo_sequences: 0,
                    observed_ns: t(5250),
                }));
                h.worker("go-1").push(read(Rd {
                    op: "r-after",
                    node: "primary",
                    key: "k1",
                    policy: ReadPolicy::Primary,
                    token: None,
                    snapshot: 14,
                    tail: &[(1, "e1")],
                    length: 1,
                    version: 2,
                    invoke: 5300,
                    ret: 5310,
                }));
            },
        },
        Counterexample {
            name: "a causal read missing its token's writes, in the window",
            class: "causal_read_missing_write",
            complete: true,
            continuous: true,
            plant: |h| {
                let r = h.read_mut("r2");
                r.length = Some(1);
                r.tail = vec![TailEntry {
                    position: 1,
                    element: "e1".into(),
                }];
            },
        },
        Counterexample {
            name: "an unknown write read and then absent from the final log",
            class: "unstable_unknown_write",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-1").push(unknown_write(
                    "default",
                    "primary",
                    "k2",
                    "eu",
                    "RDB-UNCERTAIN-0101",
                    5500,
                    5510,
                ));
                h.worker("rust-1").push(read(Rd {
                    op: "r11",
                    node: "primary",
                    key: "k2",
                    policy: ReadPolicy::Primary,
                    token: None,
                    snapshot: 15,
                    tail: &[(1, "e3"), (2, "e5"), (3, "eu")],
                    length: 3,
                    version: 2,
                    invoke: 5600,
                    ret: 5610,
                }));
            },
        },
        Counterexample {
            name: "a read at snapshot 13 lacks the write committed at 11",
            class: "read_snapshot_inconsistent",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("go-1").push(read(Rd {
                    op: "r9",
                    node: "follower",
                    key: "k1",
                    policy: ReadPolicy::Causal,
                    token: Some(10),
                    snapshot: 13,
                    tail: &[(1, "e1")],
                    length: 1,
                    version: 1,
                    invoke: 900,
                    ret: 905,
                }));
            },
        },
        Counterexample {
            name: "a first execution reported as replayed",
            class: "replay_flag_inconsistent",
            complete: true,
            continuous: true,
            plant: |h| h.write_mut("w1").replayed = true,
        },
        Counterexample {
            name: "a replay reported as a fresh execution",
            class: "replay_flag_inconsistent",
            complete: true,
            continuous: true,
            plant: |h| {
                let mut again = h.write_mut("w2").clone();
                again.attempt = 1;
                again.invoke_ns = t(1200);
                again.return_ns = t(1210);
                h.worker("rust-1").push(Record::Write(again));
            },
        },
        Counterexample {
            name: "a lost write whose position a later write took",
            class: "lost_acknowledged_write",
            complete: true,
            continuous: false,
            plant: |h| {
                h.worker("rust-1")
                    .push(ok_write("w7", "k1", "e7", 15, 3, 5300, 5310));
                final_logs(h, "k1", &["e1", "e2", "e7"]);
            },
        },
        // Round two of the review.
        Counterexample {
            name: "an unknown write read at or below the frontier, then missed after promotion",
            class: "stale_read",
            complete: true,
            continuous: true,
            plant: |h| {
                let mut write = unknown_write(
                    "b",
                    "b-primary",
                    "kb3",
                    "ebu",
                    "RDB-UNCERTAIN-0101",
                    2000,
                    2010,
                );
                if let Record::Write(w) = &mut write {
                    w.op = "wbu".into();
                }
                let seen = b_key_read("rbu0", "b-primary", "kb3", 3, &[(1, "ebu")], 2050, 2060);
                let missed = b_key_read("rbu1", "b-follower", "kb3", 5, &[], 3500, 3510);
                h.worker("rust-b").extend([write, seen, missed]);
                h.worker("orchestrator").push(support::log(
                    "cp-b",
                    "b",
                    "b-follower",
                    "kb3",
                    &["ebu"],
                ));
            },
        },
        Counterexample {
            name: "an execution failure in a fault-free window",
            class: "unexpected_error",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-1").push(support::failed(
                    "wc0",
                    0,
                    "k8",
                    "ec0",
                    ResultClass::Failed,
                    "RDB-COMMAND-0102",
                    100_000,
                    100_005,
                ));
            },
        },
        Counterexample {
            name: "a freshness refusal on a causal read in a fault-free window",
            class: "unexpected_error",
            complete: true,
            continuous: true,
            plant: |h| {
                let mut refused = read(Rd {
                    op: "rf",
                    node: "follower",
                    key: "k1",
                    policy: ReadPolicy::Causal,
                    token: Some(14),
                    snapshot: 0,
                    tail: &[],
                    length: 0,
                    version: 1,
                    // Past the last recovery (1,500 ms) plus the 60 s grace.
                    invoke: 100_000,
                    ret: 100_010,
                });
                if let Record::Read(r) = &mut refused {
                    r.result = ResultClass::Failed;
                    r.error = Some("RDB-PROJECTION-0103".into());
                    r.snapshot = None;
                    r.length = None;
                    r.contract_version = None;
                }
                h.worker("go-1").push(refused);
            },
        },
        Counterexample {
            name: "an internal defect inside a restart window",
            class: "unexpected_error",
            complete: true,
            continuous: true,
            plant: |h| {
                h.worker("rust-1").push(support::failed(
                    "wi",
                    0,
                    "k8",
                    "ei",
                    ResultClass::Failed,
                    "RDB-INTERNAL-0001",
                    1200,
                    1210,
                ));
            },
        },
        Counterexample {
            name: "a history declaring a profile the manifest does not bind",
            class: "profile_mismatch",
            complete: true,
            continuous: true,
            plant: lying_profile,
        },
        Counterexample {
            name: "a lying profile B declaration does not excuse a lost profile A write",
            class: "lost_acknowledged_write",
            complete: true,
            continuous: false,
            plant: lying_profile,
        },
    ]
}

fn fence(database: &str, incarnation: u64, frontier: u64, head: u64, at: u64) -> Record {
    Record::Fence(Fence {
        database: database.into(),
        fenced_incarnation: incarnation,
        follower_frontier: frontier,
        primary_head: head,
        observed_ns: t(at),
    })
}

fn probe(database: &str, node: &str, round: u64, at: u64, plus_ns: u64) -> Record {
    Record::Probe(Probe {
        round,
        node: node.into(),
        database: database.into(),
        invoke_ns: t(at),
        return_ns: t(at) + plus_ns,
        accepted: true,
        incarnation: Some(1),
        error: None,
    })
}

// req: END-015, END-016, END-017, END-020, REP-005
#[test]
fn history_oracle_detects_the_review_counterexamples() {
    let mut missed = Vec::new();
    for case in counterexamples() {
        let dir = ScratchDir::new("history-review").unwrap();
        let mut history = clean();
        (case.plant)(&mut history);
        let (complete, continuous) = run(&history, dir.path());
        if case.complete && !has(&complete, case.class) {
            missed.push(format!(
                "complete missed {}: {:?}",
                case.name, complete.counts
            ));
        }
        if case.continuous && !has(&continuous, case.class) {
            missed.push(format!(
                "continuous missed {}: {:?}",
                case.name, continuous.counts
            ));
        }
    }
    assert!(
        missed.is_empty(),
        "undetected counterexamples:\n{}",
        missed.join("\n")
    );
}

struct Accepted {
    name: &'static str,
    plant: fn(&mut History),
}

fn accepted() -> Vec<Accepted> {
    vec![
        Accepted {
            name: "profile B: primary reads on the old primary, then on the new one",
            plant: |h| {
                h.worker("rust-b").push(b_read(
                    "rb1",
                    "b-primary",
                    6,
                    &[(1, "eb1"), (2, "eb2")],
                    3120,
                    3130,
                ));
                h.worker("rust-b")
                    .push(b_read("rb2", "b-follower", 5, &[(1, "eb1")], 3350, 3360));
            },
        },
        Accepted {
            name: "profile B: a lost key re-executes on the new primary",
            plant: |h| {
                let mut again = h
                    .worker("rust-b")
                    .iter()
                    .find_map(|r| match r {
                        Record::Write(w) if w.op == "wb2" => Some(w.clone()),
                        _ => None,
                    })
                    .unwrap();
                again.attempt = 1;
                again.node = "b-follower".into();
                again.commit_sequence = Some(7);
                again.incarnation = Some(2);
                again.position = Some(3);
                again.invoke_ns = t(3500);
                again.return_ns = t(3510);
                h.worker("rust-b").push(Record::Write(again));
                for record in h.worker("orchestrator") {
                    if let Record::Log(l) = record
                        && l.checkpoint == "cp-b"
                    {
                        l.elements.push("eb2".into());
                        l.length = 3;
                    }
                }
            },
        },
        Accepted {
            name: "a freshness refusal on a causal follower read inside a restart window",
            plant: |h| {
                let mut refused = read(Rd {
                    op: "rf",
                    node: "follower",
                    key: "k1",
                    policy: ReadPolicy::Causal,
                    token: Some(14),
                    snapshot: 0,
                    tail: &[],
                    length: 0,
                    version: 1,
                    invoke: 1200,
                    ret: 1210,
                });
                if let Record::Read(r) = &mut refused {
                    r.result = ResultClass::Failed;
                    r.error = Some("RDB-PROJECTION-0103".into());
                    r.snapshot = None;
                    r.length = None;
                    r.contract_version = None;
                }
                h.worker("go-1").push(refused);
            },
        },
        Accepted {
            // Input validation stores no outcome, so the key stays free.
            name: "an invalid first input, then the stored execution of another",
            plant: |h| {
                let mut refused = support::failed(
                    "w0",
                    0,
                    "k2",
                    "e3-refused",
                    ResultClass::Failed,
                    "RDB-INPUT-0101",
                    250,
                    260,
                );
                if let Record::Write(w) = &mut refused {
                    w.idempotency_key = "idem-e3".into();
                    w.input_digest = digest("another input");
                }
                h.worker("rust-1").insert(1, refused);
            },
        },
    ]
}

#[test]
fn history_oracle_accepts_correct_profile_b_and_retry_histories() {
    let mut rejected = Vec::new();
    for case in accepted() {
        let dir = ScratchDir::new("history-accepted").unwrap();
        let mut history = clean();
        (case.plant)(&mut history);
        let (complete, continuous) = run(&history, dir.path());
        if !complete.passed() {
            rejected.push(format!(
                "complete rejected {}: {:?}",
                case.name, complete.violations
            ));
        }
        if !continuous.passed() {
            rejected.push(format!(
                "continuous rejected {}: {:?}",
                case.name, continuous.violations
            ));
        }
    }
    assert!(
        rejected.is_empty(),
        "correct histories rejected:\n{}",
        rejected.join("\n")
    );
}
