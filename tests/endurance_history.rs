#![forbid(unsafe_code)]
// req: END-007, END-008, END-015, END-016, END-017, END-020, REP-005
//! The client history oracle at its public boundary: recorded history files
//! in, a bounded report out.
//!
//! A clean synthetic campaign history passes both modes; each planted defect
//! is detected with its named class, including the negative controls (a lost
//! acknowledged write, a stale read, a dirty read, and a duplicate
//! application). The adversarial review's counterexamples are detected, and
//! its correct profile B and retry histories pass. The four language
//! recorders write files the checker accepts, on one clock, and the complete
//! check's memory does not grow with history length.

#[path = "endurance_history/support.rs"]
mod support;

#[path = "endurance_history/review.rs"]
mod review;

#[path = "endurance_history/memory.rs"]
mod memory;

#[path = "endurance_history/campaign_workload.rs"]
mod campaign_workload;

use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::history::histogram::{LatencyHistogram, MAX_NS, MIN_NS};
use riffdb_testkit_server::history::record::*;
use riffdb_testkit_server::history::recorder::{Recorder, monotonic_ns};
use riffdb_testkit_server::history::{
    Report, ViolationClass as V, check_complete, check_continuous,
};
use std::path::{Path, PathBuf};
use std::process::Command;
use support::{History, MS, Rd, S, clean, digest, log, read, t};

fn run(history: &History, dir: &Path) -> (Report, Report) {
    let files: Vec<PathBuf> = history.write(dir);
    let scratch = dir.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let config = support::config();
    let complete = check_complete(&files, &scratch, &config).unwrap();
    assert_eq!(
        std::fs::read_dir(&scratch).unwrap().count(),
        0,
        "the complete check leaves its scratch directory empty"
    );
    let continuous = check_continuous(&files, &scratch, &config).unwrap();
    (complete, continuous)
}

fn final_logs(h: &mut History, key: &str, elements: &[&str]) {
    for record in h.worker("orchestrator") {
        if let Record::Log(l) = record
            && l.checkpoint == "cp-final"
            && l.key == key
        {
            *record = log("cp-final", "default", &l.node.clone(), key, elements);
        }
    }
}

fn edit<T>(
    h: &mut History,
    worker: &str,
    pick: impl Fn(&mut Record) -> Option<&mut T>,
    change: impl Fn(&mut T),
) {
    let record = h
        .worker(worker)
        .iter_mut()
        .find_map(pick)
        .expect("the record to edit");
    change(record);
}

struct Defect {
    name: &'static str,
    class: V,
    /// Whether the sliding-window check must also catch it.
    continuous: bool,
    plant: fn(&mut History),
}

fn defects() -> Vec<Defect> {
    vec![
        Defect {
            name: "lost acknowledged write (negative control)",
            class: V::LostAcknowledgedWrite,
            continuous: false,
            plant: |h| final_logs(h, "k1", &["e1", "e2"]),
        },
        Defect {
            name: "visible failed write",
            class: V::FailedWriteVisible,
            continuous: false,
            plant: |h| final_logs(h, "k1", &["e1", "e2", "e6", "e4"]),
        },
        Defect {
            name: "dirty read of a failed write (negative control)",
            class: V::FailedWriteVisible,
            continuous: true,
            plant: |h| {
                let r = h.read_mut("r3");
                r.length = Some(2);
                r.tail = vec![
                    TailEntry {
                        position: 1,
                        element: "e1".into(),
                    },
                    TailEntry {
                        position: 2,
                        element: "e4".into(),
                    },
                ];
            },
        },
        Defect {
            name: "duplicate effect of one idempotency key",
            class: V::DuplicateEffect,
            continuous: true,
            plant: |h| {
                // A second acknowledged retry of w5 committed again.
                let mut again = h
                    .worker("rust-1")
                    .iter()
                    .find_map(|r| match r {
                        Record::Write(w) if w.op == "w5" && w.attempt == 1 => Some(w.clone()),
                        _ => None,
                    })
                    .expect("the retried w5");
                again.attempt = 2;
                again.commit_sequence = Some(15);
                again.invoke_ns = t(1310);
                again.return_ns = t(1320);
                h.worker("rust-1").push(Record::Write(again));
            },
        },
        Defect {
            name: "duplicate application in the order (negative control)",
            class: V::DuplicateEffect,
            continuous: false,
            plant: |h| final_logs(h, "k2", &["e3", "e5", "e5"]),
        },
        Defect {
            name: "non-prefix read",
            class: V::NonPrefixRead,
            continuous: false,
            plant: |h| {
                h.read_mut("r3").tail = vec![TailEntry {
                    position: 1,
                    element: "e2".into(),
                }]
            },
        },
        Defect {
            name: "stale linearizable read (negative control)",
            class: V::StaleRead,
            continuous: true,
            plant: |h| {
                let r = h.read_mut("r4");
                r.length = Some(1);
                r.tail = vec![TailEntry {
                    position: 1,
                    element: "e1".into(),
                }];
            },
        },
        Defect {
            name: "causal read missing its token's writes",
            class: V::CausalReadMissingWrite,
            continuous: false,
            plant: |h| {
                let r = h.read_mut("r2");
                r.length = Some(1);
                r.tail = vec![TailEntry {
                    position: 1,
                    element: "e1".into(),
                }];
            },
        },
        Defect {
            name: "two primaries",
            class: V::TwoPrimaries,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Probe(p) if p.node == "follower" => Some(p),
                        _ => None,
                    },
                    |p| {
                        p.accepted = true;
                        p.incarnation = Some(1);
                        p.error = None;
                    },
                );
            },
        },
        Defect {
            name: "contract version regression",
            class: V::ContractVersionRegressed,
            continuous: true,
            plant: |h| h.write_mut("w6").contract_version = Some(1),
        },
        Defect {
            name: "misclassified error",
            class: V::MisclassifiedError,
            continuous: true,
            plant: |h| h.write_mut("w4").result = ResultClass::Unknown,
        },
        Defect {
            name: "untyped error",
            class: V::UntypedError,
            continuous: true,
            plant: |h| h.write_mut("w4").error = Some("connection reset".into()),
        },
        Defect {
            name: "non-conserved consumer effect",
            class: V::ConsumerEffectNotConserved,
            continuous: true,
            plant: |h| {
                h.worker("python-consumer").push(Record::Effect(Effect {
                    database: "default".into(),
                    consumer: "c1".into(),
                    event_id: "ev1".into(),
                    at_ns: t(1440),
                }));
            },
        },
        Defect {
            name: "saga conservation break",
            class: V::SagaConservationBroken,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Conservation(c) => Some(c),
                        _ => None,
                    },
                    |c| c.observed = 99,
                );
            },
        },
        Defect {
            name: "saga left neither terminal nor recorded",
            class: V::SagaNotTerminal,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Saga(s) if s.saga_id == "s2" => Some(s),
                        _ => None,
                    },
                    |s| s.uncompensated_steps = None,
                );
            },
        },
        Defect {
            name: "ANN result out of scope",
            class: V::AnnOutOfScope,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Ann(a) => Some(a),
                        _ => None,
                    },
                    |a| a.results[1].organization = "o2".into(),
                );
            },
        },
        Defect {
            name: "ANN recall below target",
            class: V::AnnRecallBelowTarget,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Ann(a) => Some(a),
                        _ => None,
                    },
                    |a| a.exact = vec!["a".into(), "b".into(), "c".into(), "d".into()],
                );
            },
        },
        Defect {
            name: "history_pruned inside the hold budget",
            class: V::HistoryPrunedWithinHoldBudget,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::ReplicationRefusal(r) => Some(r),
                        _ => None,
                    },
                    |r| r.lag_sequences = 50,
                );
            },
        },
        Defect {
            name: "projection invalidated by a prune",
            class: V::ProjectionInvalidatedByPrune,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::ProjectionStatus(p) => Some(p),
                        _ => None,
                    },
                    |p| {
                        p.lifecycle = "invalid".into();
                        p.failure = Some("missing_commit".into());
                    },
                );
            },
        },
        Defect {
            name: "profile B range differs from the derived one",
            class: V::AcceptedLossRangeDiffers,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "rust-b",
                    |r| match r {
                        Record::Promotion(p) => Some(p),
                        _ => None,
                    },
                    |p| p.rpo_sequences = 2,
                );
            },
        },
        Defect {
            name: "profile B write lost outside the derived range",
            class: V::LostAcknowledgedWrite,
            continuous: false,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Log(l) if l.checkpoint == "cp-b" => Some(l),
                        _ => None,
                    },
                    |l| {
                        l.elements = vec!["eb3".into()];
                        l.length = 1;
                    },
                );
            },
        },
        Defect {
            name: "overflowed latency sample",
            class: V::LatencySampleOutOfRange,
            continuous: true,
            plant: |h| {
                let w = h.write_mut("w1");
                w.invoke_ns = w.return_ns - 121 * S;
            },
        },
        Defect {
            name: "fault-free latency above its ceiling",
            class: V::FaultFreeLatencyAboveCeiling,
            continuous: true,
            plant: |h| {
                // A two-second primary read in a later, fault-free window.
                h.worker("go-1").push(read(Rd {
                    op: "r-slow",
                    node: "primary",
                    key: "k2",
                    policy: ReadPolicy::Primary,
                    token: None,
                    snapshot: 14,
                    tail: &[(1, "e3"), (2, "e5")],
                    length: 2,
                    version: 2,
                    invoke: 400_000,
                    ret: 402_000,
                }));
            },
        },
        Defect {
            name: "unexplained retry",
            class: V::UnexplainedRetry,
            continuous: true,
            plant: |h| h.write_mut("w2").attempt = 1,
        },
        Defect {
            name: "retry budget exceeded",
            class: V::RetryBudgetExceeded,
            continuous: true,
            plant: |h| {
                for record in h.worker("rust-1") {
                    if let Record::Write(w) = record
                        && w.op == "w5"
                        && w.attempt == 1
                    {
                        w.attempt = 4;
                    }
                }
            },
        },
        Defect {
            name: "recovery never reached",
            class: V::RecoveryCeilingExceeded,
            continuous: true,
            plant: |h| {
                // A failover after the last acknowledged write: nothing
                // ever witnesses its recovery.
                let orchestrator = h.worker("orchestrator");
                orchestrator.push(Record::Fault(Fault {
                    id: "f-failover".into(),
                    class: FaultClass::Failover,
                    injected_ns: t(5300),
                }));
                orchestrator.push(Record::Recovered(Recovered {
                    id: "f-failover".into(),
                    recovered_ns: t(5400),
                }));
            },
        },
        Defect {
            name: "idempotency key accepted a different input",
            class: V::IdempotencyInputNotRefused,
            continuous: true,
            plant: |h| {
                // A retry of a committed key with another input is accepted.
                let mut reuse = h.write_mut("w1").clone();
                reuse.attempt = 1;
                reuse.input_digest = digest("another input");
                reuse.replayed = true;
                reuse.invoke_ns = t(1200);
                reuse.return_ns = t(1210);
                h.worker("rust-1").push(Record::Write(reuse));
            },
        },
        Defect {
            name: "two writes share one commit sequence",
            class: V::CommitSequenceReused,
            continuous: false,
            plant: |h| h.write_mut("w2").commit_sequence = Some(10),
        },
        Defect {
            name: "replica final logs differ",
            class: V::ReplicaLogsDiffer,
            continuous: false,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Log(l) if l.node == "follower" && l.key == "k1" => Some(l),
                        _ => None,
                    },
                    |l| {
                        l.elements.pop();
                        l.length -= 1;
                    },
                );
            },
        },
        Defect {
            name: "phantom write",
            class: V::PhantomWrite,
            continuous: false,
            plant: |h| final_logs(h, "k1", &["e1", "e2", "e6", "ghost"]),
        },
        Defect {
            name: "uncommitted intent delivered",
            class: V::UncommittedIntentDelivered,
            continuous: false,
            plant: |h| {
                h.worker("python-consumer").push(Record::Effect(Effect {
                    database: "default".into(),
                    consumer: "c1".into(),
                    event_id: "ev-never".into(),
                    at_ns: t(1450),
                }));
            },
        },
        Defect {
            name: "outbox differs from committed intents",
            class: V::OutboxDiffers,
            continuous: false,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Outbox(o) => Some(o),
                        _ => None,
                    },
                    |o| o.event_ids.truncate(1),
                );
            },
        },
        Defect {
            name: "replica digests differ",
            class: V::ReplicaDigestsDiffer,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Checkpoint(c) if c.id == "cp-final" => Some(c),
                        _ => None,
                    },
                    |c| c.nodes[1].content_digest = "content-other".into(),
                );
            },
        },
        Defect {
            name: "projection differs from its recomputation",
            class: V::ProjectionDiffers,
            continuous: true,
            plant: |h| {
                edit(
                    h,
                    "orchestrator",
                    |r| match r {
                        Record::Checkpoint(c) if c.id == "cp-final" => Some(c),
                        _ => None,
                    },
                    |c| c.nodes[0].projections[0].recomputed_digest = "groups-2".into(),
                );
            },
        },
        Defect {
            name: "consumer position regressed",
            class: V::ConsumerPositionRegressed,
            continuous: true,
            plant: |h| {
                h.worker("python-consumer")
                    .push(Record::ConsumerPosition(ConsumerPosition {
                        database: "default".into(),
                        consumer: "c1".into(),
                        node: "primary".into(),
                        position: 1,
                        at_ns: t(1460),
                    }));
            },
        },
    ]
}

// req: END-021
#[test]
fn history_oracle_accepts_the_clean_synthetic_history_in_both_modes() {
    let dir = ScratchDir::new("history-clean").unwrap();
    let (complete, continuous) = run(&clean(), dir.path());
    assert!(
        complete.passed(),
        "complete check rejected the clean history: {complete:#?}"
    );
    assert!(
        continuous.passed(),
        "continuous check rejected the clean history: {continuous:#?}"
    );
    assert_eq!(complete.mode, "complete");
    assert_eq!(continuous.mode, "continuous");
    assert!(complete.totals.write_attempts >= 9 && complete.totals.retries == 1);
    assert!(complete.counterexample.is_empty());
}

// req: END-020
#[test]
fn history_oracle_detects_every_injected_defect_class() {
    let mut missed = Vec::new();
    for defect in defects() {
        let dir = ScratchDir::new("history-defect").unwrap();
        let mut history = clean();
        (defect.plant)(&mut history);
        let (complete, continuous) = run(&history, dir.path());
        if !complete.has(defect.class) {
            missed.push(format!(
                "complete missed {}: {:?}",
                defect.name, complete.counts
            ));
            continue;
        }
        let first = complete
            .violations
            .iter()
            .find(|v| v.class == defect.class)
            .expect("a listed violation");
        assert!(
            !first.refs.is_empty() || first.detail.contains("final"),
            "{}",
            defect.name
        );
        assert!(
            !complete.counterexample.is_empty() && complete.counterexample.len() <= 8,
            "{}: the counterexample quotes the first violation's records, bounded",
            defect.name
        );
        if defect.continuous && !continuous.has(defect.class) {
            missed.push(format!(
                "continuous missed {}: {:?}",
                defect.name, continuous.counts
            ));
        }
    }
    assert!(
        missed.is_empty(),
        "undetected defects:\n{}",
        missed.join("\n")
    );
}

#[test]
fn history_oracle_refuses_malformed_and_out_of_order_files() {
    let dir = ScratchDir::new("history-malformed").unwrap();
    let files = clean().write(dir.path());
    let scratch = dir.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let mut text = std::fs::read_to_string(&files[0]).unwrap();
    text.push_str("{\"kind\":\"write\",\"unknown_field\":1}\n");
    std::fs::write(&files[0], &text).unwrap();
    let report = check_complete(&files, &scratch, &support::config()).unwrap();
    assert!(report.has(V::MalformedHistory), "{:?}", report.counts);

    let headless = dir.join("headless.history.jsonl");
    let body: String = text.lines().skip(1).map(|l| format!("{l}\n")).collect();
    std::fs::write(&headless, body).unwrap();
    let report = check_continuous(&[headless], &scratch, &support::config()).unwrap();
    assert!(report.has(V::MalformedHistory), "{:?}", report.counts);
}

#[test]
fn latency_histogram_keeps_an_exact_maximum_and_refuses_out_of_range_samples() {
    let mut histogram = LatencyHistogram::new();
    for sample in [MIN_NS, 5 * MS, 7 * MS, 999 * MS + 123] {
        histogram.record(sample).unwrap();
    }
    assert!(histogram.record(MIN_NS - 1).is_err());
    assert!(histogram.record(MAX_NS + 1).is_err());
    histogram.record(MAX_NS).unwrap();
    let summary = histogram.summary();
    assert_eq!(summary.count, 5);
    assert_eq!(summary.max_ns, MAX_NS, "the maximum is exact");
    assert!(summary.p50_ns >= 7 * MS && summary.p50_ns <= 7 * MS + 7 * MS / 128 + 1);
    assert!(summary.p999_ns <= summary.max_ns);
    // Relative bucket error stays below 1/128 across the range.
    for sample in [MIN_NS, 3 * MIN_NS + 7, 10 * MS + 1, 60 * S + 3, MAX_NS] {
        let mut one = LatencyHistogram::new();
        one.record(sample).unwrap();
        one.record(MAX_NS).unwrap();
        let p50 = one.quantile(1, 2);
        assert!(
            p50 >= sample && p50 - sample <= sample / 128 + 1,
            "{sample} -> {p50}"
        );
    }
}

fn recorders() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/endurance_history/recorders")
}

fn tool(name: &str) -> bool {
    Command::new(name)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
        || Command::new(name)
            .arg("version")
            .output()
            .is_ok_and(|o| o.status.success())
}

/// Runs one language's recorder self-test, which writes a scripted history
/// to `path`.
fn record_with(language: Language, path: &Path) -> Option<()> {
    let root = recorders();
    let mut command = match language {
        Language::Python => {
            let mut c = Command::new("python3");
            c.args(["-I", "-B"]).arg(root.join("python/selftest.py"));
            c
        }
        Language::Typescript => {
            let mut c = Command::new("node");
            c.arg(root.join("typescript/selftest.ts"));
            c
        }
        Language::Go => {
            let mut c = Command::new("go");
            c.current_dir(root.join("go"))
                .env("GOFLAGS", "-mod=mod")
                .env("GOWORK", "off")
                .args(["run", "./cmd/selftest"]);
            c
        }
        Language::Rust => return None,
    };
    let output = command.arg(path).output().expect("the recorder runs");
    assert!(
        output.status.success(),
        "{language:?} recorder failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Some(())
}

// req: END-016
#[test]
fn every_language_recorder_writes_the_shared_format_on_the_shared_clock() {
    let dir = ScratchDir::new("history-recorders").unwrap();
    let mut files = Vec::new();
    let rust = dir.join("rust.history.jsonl");
    let recorder = Recorder::create(&rust, "rust-self", Language::Rust).unwrap();
    let before = monotonic_ns();
    recorder
        .finish(|ret| {
            Record::Write(Write {
                op: "rust-w1".into(),
                attempt: 0,
                invoke_ns: before,
                return_ns: ret.max(before + 1_000),
                node: "primary".into(),
                database: "selftest".into(),
                key: "rust-k".into(),
                element: "rust-e1".into(),
                idempotency_key: "rust-i1".into(),
                input_digest: digest("rust-e1"),
                result: ResultClass::Failed,
                error: Some("RDB-INPUT-0101".into()),
                commit_sequence: None,
                incarnation: None,
                contract_version: None,
                replayed: false,
                outcome_digest: None,
                position: None,
            })
        })
        .unwrap();
    recorder.flush().unwrap();
    files.push(rust);
    for language in [Language::Go, Language::Typescript, Language::Python] {
        let name = match language {
            Language::Go => "go",
            Language::Typescript => "node",
            _ => "python3",
        };
        // Fail closed: a recorder that cannot run is a recorder unproven.
        assert!(
            tool(name),
            "{name} is required to prove the {language:?} recorder"
        );
        let path = dir.join(format!("{language:?}.history.jsonl").to_lowercase());
        let start = monotonic_ns();
        record_with(language, &path).unwrap();
        let end = monotonic_ns();
        let text = std::fs::read_to_string(&path).unwrap();
        let mut lines = text.lines();
        let header: Record = serde_json::from_str(lines.next().unwrap()).unwrap();
        let Record::Header(header) = header else {
            panic!("{language:?}: no header")
        };
        assert_eq!(header.language, language);
        // The anchor pairs the shared clock with the wall clock: its offset
        // is this process's own, within a second.
        let own = riffdb_testkit_server::history::recorder::anchor_now().offset_ns();
        assert!(
            (header.anchor.offset_ns() - own).abs() < 1_000_000_000,
            "{language:?} anchors the shared clock to the wall clock"
        );
        let mut count = 0;
        for line in lines {
            let record: Record = serde_json::from_str(line).unwrap_or_else(|e| {
                panic!("{language:?} wrote a record outside the format: {e}: {line}")
            });
            record
                .validate()
                .unwrap_or_else(|e| panic!("{language:?}: {e}: {line}"));
            if let Some(order) = record.order_ns() {
                assert!(
                    (start..=end).contains(&order),
                    "{language:?} times lie on the shared clock: {start} <= {order} <= {end}"
                );
            }
            count += 1;
        }
        assert!(count >= 3, "{language:?} recorded its scripted operations");
        files.push(path);
    }
    let scratch = dir.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let report = check_continuous(&files, &scratch, &support::config()).unwrap();
    assert!(report.passed(), "{report:#?}");
}
