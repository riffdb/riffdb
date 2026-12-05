#![forbid(unsafe_code)]
// req: END-013, END-019
//! The multi-node endurance validator at its public boundary: a receipt and
//! its bound documents in, a classification out.
//!
//! One complete qualifying campaign attempt is built from the ADR-0386
//! topology shape, a frozen manifest, a catalog and schedule, witnessed
//! action results, the ledger, provider records, host validity, and a clean
//! recorded history. Each self-test case plants one failure class of
//! ADR-0385 decisions 9, 17, and 18 or ADR-0386 decisions 2 to 6 and states
//! the class or rejection the validator must derive.

use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::endurance::budget::{
    CAMPAIGN_CEILING_MINUTES, CAMPAIGN_PHASES, Lifetime, MINUTE_MS, Phase, deadline_ms,
    planned_machine_minutes, teardown_due, used_machine_ms,
};
use riffdb_testkit_server::endurance::disclosure::{
    DisclosureClass, classify_text, scan, shape_findings,
};
use riffdb_testkit_server::endurance::selftest::{self, Bundle, Expect, T0};
use riffdb_testkit_server::endurance::topology::check_committed;
use riffdb_testkit_server::endurance::validate::Classification;
use riffdb_testkit_server::endurance::{FindingCode, canonical_bytes};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The threads that validate self-test cases at once. Each case builds and
/// validates a complete campaign bundle, its whole history checked twice,
/// about one CPU-second in a debug build; the cases are independent, each in
/// its own directory. `.config/nextest.toml` reserves this many test threads
/// for the tests that run every case.
const CASE_WORKERS: usize = 4;

fn run_cases(root: &Path, requirement: Option<&str>) -> usize {
    let cases = selftest::cases();
    let selected = cases
        .iter()
        .enumerate()
        .filter(|(_, case)| requirement.is_none_or(|r| r == case.requirement))
        .collect::<Vec<_>>();
    let next = AtomicUsize::new(0);
    let workers = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .clamp(1, CASE_WORKERS);
    let mut outcomes = std::thread::scope(|scope| {
        let handles = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut outcomes = Vec::new();
                    while let Some(&(index, case)) =
                        selected.get(next.fetch_add(1, Ordering::Relaxed))
                    {
                        let result = selftest::run_case(case, root, index).expect("the case runs");
                        outcomes.push((
                            index,
                            result
                                .mismatch
                                .map(|mismatch| format!("{}: {mismatch}", case.name)),
                        ));
                    }
                    outcomes
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().expect("a case worker panicked"))
            .collect::<Vec<_>>()
    });
    outcomes.sort_by_key(|(index, _)| *index);
    assert_eq!(outcomes.len(), selected.len(), "every selected case ran");
    let failures = outcomes
        .into_iter()
        .filter_map(|(_, failure)| failure)
        .collect::<Vec<_>>();
    assert!(
        failures.is_empty(),
        "self-test mismatches:\n{}",
        failures.join("\n")
    );
    selected.len()
}

#[test]
fn multi_node_endurance_validator_rejects_every_failure_class() {
    let scratch = ScratchDir::new("multi-node-endurance-classes").expect("scratch");
    let ran = run_cases(scratch.path(), None);
    assert_eq!(ran, selftest::cases().len());
    // The named classes of END-019 are among the cases.
    let names = selftest::cases()
        .iter()
        .map(|c| c.name)
        .collect::<BTreeSet<_>>();
    for required in [
        "missing catalog ID: a scenario absent from the run",
        "unwitnessed scenario",
        "oracle violation inside a host-invalid window",
        "unregistered attempt",
        "clean campaign attempt",
        // The review's counterexamples: every summary is derived from the
        // raw evidence, and every scheduled action has a result.
        "forged measured duration: the receipt claims hours the history lacks",
        "forged history-phase operations",
        "history deleted: no operation recorded",
        "profile B's database has no history",
        "no role changes recorded",
        "a scheduled action without a result",
        "a scenario scheduled for one run in a campaign",
        "a witness observed outside its action's window",
        "an evidence digest reused across actions",
        "a history fault that never recovers",
        "an unrecovered fault does not excuse a later violation",
        // The round-two review's counterexamples.
        "a hung harness: two operations 23 hours apart",
        "a sparse measured hour",
        "a recovery long after its healing action",
        "an injection outside its action's window",
        "history files whose clock anchors disagree",
        "identical host identity: every machine one boot",
        "an unwitnessed heal: no recovery and no witness",
        "an unwitnessed restart: no recovery and no witness",
        // The final review's counterexamples.
        "a recovery attributed to a later heal of the same slot",
        "an injection on a slot another fault holds open",
        "a partition healed on one of its two links",
        "a kill and restart of a slot an earlier fault used",
        "writes hang while reads keep polling",
        "writes that fail are not progress",
        "a cloud campaign without an independent host record",
        "an independent host record naming another boot",
        "an independent host record missing a machine",
        "the manifest rewritten after registration",
        "a shake-down digest that resolves to nothing",
    ] {
        assert!(names.contains(required), "no case {required}");
    }
    // Every class of decision 17 except shake_down is derived by some case;
    // shake_down is proven by the local exit gate's receipt.
    let derived = selftest::cases()
        .iter()
        .filter_map(|c| match c.expect {
            Expect::Class(class, _) => Some(class),
            Expect::Rejected(_) => None,
        })
        .collect::<BTreeSet<_>>();
    for class in [
        Classification::Qualifying,
        Classification::Partial,
        Classification::Failed,
        Classification::InvalidHost,
        Classification::Interrupted,
        Classification::OverBudget,
    ] {
        assert!(derived.contains(&class), "no case derives {class:?}");
    }
}

#[test]
fn multi_node_endurance_validator_classifies_a_shake_down_as_never_qualifying() {
    let scratch = ScratchDir::new("multi-node-endurance-shake-down").expect("scratch");
    let mut bundle = Bundle::campaign();
    bundle.manifest.kind = riffdb_testkit_server::endurance::manifest::AttemptKind::ShakeDown;
    bundle.receipt.kind = bundle.manifest.kind;
    bundle.ledger.entries[0].kind = bundle.manifest.kind;
    bundle.topology.kind = riffdb_testkit_server::endurance::topology::TopologyKind::Local;
    let verdict = bundle
        .verdict(scratch.path(), Some((Classification::ShakeDown, None)))
        .expect("validates");
    assert_eq!(
        verdict.class,
        Some(Classification::ShakeDown),
        "{:?}",
        verdict.findings
    );
    assert!(!verdict.qualifying());
    // A shake-down with an oracle violation is still failed (decision 17).
    let mut bundle = Bundle::campaign();
    bundle.manifest.kind = riffdb_testkit_server::endurance::manifest::AttemptKind::ShakeDown;
    bundle.receipt.kind = bundle.manifest.kind;
    bundle.ledger.entries[0].kind = bundle.manifest.kind;
    bundle.topology.kind = riffdb_testkit_server::endurance::topology::TopologyKind::Local;
    for record in &mut bundle.history[0] {
        if let riffdb_testkit_server::history::record::Record::Log(log) = record {
            log.elements.pop();
            log.length -= 1;
        }
    }
    let verdict = bundle
        .verdict(
            &scratch.path().join("failed"),
            Some((Classification::Failed, None)),
        )
        .expect("validates");
    assert_eq!(
        verdict.class,
        Some(Classification::Failed),
        "{:?}",
        verdict.findings
    );
}

// req: END-025
#[test]
fn multi_node_endurance_validator_enforces_attempt_budget_and_teardown() {
    // The frozen table fits the ceiling with the stated 1.25 machine-hours
    // of margin.
    assert_eq!(planned_machine_minutes(&CAMPAIGN_PHASES), 8805);
    assert_eq!(CAMPAIGN_CEILING_MINUTES, 148 * 60);
    // The pre-measurement deadline is cumulative from the attempt's start.
    let pre = CAMPAIGN_PHASES[0];
    assert_eq!(pre.phase, Phase::PreMeasurement);
    assert_eq!(deadline_ms(&pre, T0, T0 + 7_000_000), T0 + 180 * MINUTE_MS);
    let close_out = CAMPAIGN_PHASES[5];
    assert_eq!(
        deadline_ms(&close_out, T0, T0 + 1000),
        T0 + 1000 + 15 * MINUTE_MS
    );
    // Teardown starts when used machine time plus deletion time reaches
    // the ceiling, not after.
    let live = vec![
        Lifetime {
            created_ms: T0,
            deleted_ms: None,
        };
        5
    ];
    let ceiling_ms = CAMPAIGN_CEILING_MINUTES * MINUTE_MS;
    let deletion = 5 * MINUTE_MS;
    let due_at = T0 + (ceiling_ms - 5 * deletion) / 5;
    assert!(!teardown_due(
        &live,
        due_at - 1000,
        deletion,
        CAMPAIGN_CEILING_MINUTES
    ));
    assert!(teardown_due(
        &live,
        due_at,
        deletion,
        CAMPAIGN_CEILING_MINUTES
    ));
    // A machine without a deletion record keeps counting.
    assert_eq!(used_machine_ms(&live[..1], T0 + 1000), 1000);

    let scratch = ScratchDir::new("multi-node-endurance-budget").expect("scratch");
    let ran = run_cases(scratch.path(), Some("END-025"));
    assert!(ran >= 6, "the END-025 cases ran: {ran}");
}

// req: END-026
#[test]
fn multi_node_endurance_rejects_a_committed_cloud_topology() {
    let shape = selftest::campaign_topology();
    let local = {
        let mut local = shape.clone();
        local.kind = riffdb_testkit_server::endurance::topology::TopologyKind::Local;
        local
    };
    let local_bytes = canonical_bytes(&local).expect("serializes");
    assert!(
        check_committed(
            "fixtures/endurance/multi-node-topology-local-v1.json",
            &local_bytes
        )
        .is_empty()
    );
    // The shape of a cloud topology, without placement, is a cloud kind.
    let cloud_bytes = canonical_bytes(&shape).expect("serializes");
    let findings = check_committed("fixtures/endurance/anything.json", &cloud_bytes);
    assert!(
        findings
            .iter()
            .any(|f| f.code == FindingCode::CommittedCloudTopology)
    );
    // A local description carrying a zone, an address, or a resource name.
    for (key, value) in [
        ("zone", "us-central1-a"),
        ("address", "192.0.2.10"),
        ("resource", "test1"),
    ] {
        let mut value_json: serde_json::Value =
            serde_json::from_slice(&local_bytes).expect("parses");
        value_json["machines"][0][key] = serde_json::Value::String(value.into());
        let bytes = serde_json::to_vec(&value_json).expect("serializes");
        let findings = check_committed("docs/multi-node-topology-local.json", &bytes);
        assert!(
            findings
                .iter()
                .any(|f| f.code == FindingCode::CommittedCloudTopology),
            "{key}: {findings:?}"
        );
    }
    // A file named like a cloud topology fails whatever it holds.
    assert!(!check_committed("multi-node-topology-cloud.json", &local_bytes).is_empty());
    // A cloud topology nested anywhere in an unrelated document is found by
    // its content.
    let nested = serde_json::json!({"evidence": {"attempt": [serde_json::from_slice::<serde_json::Value>(&cloud_bytes).expect("parses")]}});
    let findings = check_committed(
        "release/evidence/anything.json",
        &serde_json::to_vec(&nested).expect("serializes"),
    );
    assert!(
        findings
            .iter()
            .any(|f| f.code == FindingCode::CommittedCloudTopology),
        "{findings:?}"
    );
    // An unrelated JSON document is not a topology.
    assert!(check_committed("fixtures/other.json", br#"{"a": 1}"#).is_empty());
    // Whatever the extension or its case, a topology is found by content: in
    // JSON lines, an upper-case extension, an object embedded in prose or a
    // code block, a JSON document held in a string, and YAML.
    let cloud = String::from_utf8(cloud_bytes.clone()).expect("UTF-8");
    let embedded = serde_json::json!({"note": cloud}).to_string();
    let double =
        serde_json::json!({"outer": serde_json::json!({"inner": cloud}).to_string()}).to_string();
    let yaml = "kind: cloud\nmachines:\n  - machine: m1\nslots:\n  - slot: a1\n";
    for (name, text) in [
        (
            "release/evidence/run.jsonl",
            format!("{{\"a\":1}}\n{cloud}\n"),
        ),
        ("fixtures/endurance/TOPOLOGY.JSON", cloud.clone()),
        (
            "docs/notes.md",
            format!("The plan:\n\n```json\n{cloud}\n```\n"),
        ),
        ("docs/inline.txt", format!("before {cloud} after")),
        ("release/evidence/wrapped.json", embedded),
        ("release/evidence/double.json", double),
        ("fixtures/endurance/topology.yaml", yaml.to_owned()),
    ] {
        let findings = check_committed(name, text.as_bytes());
        assert!(
            findings
                .iter()
                .any(|f| f.code == FindingCode::CommittedCloudTopology),
            "{name}: {findings:?}"
        );
    }
    // A binary file is not searched; a text file without a topology passes.
    assert!(check_committed("assets/logo.png", &[0x89, b'P', b'N', b'G', 0, 1, 2]).is_empty());
    assert!(check_committed("docs/plain.md", b"machines and slots, in prose").is_empty());
}

/// `bytes` as a gzip file of stored deflate blocks (no compression; the
/// check ignores the checksum).
fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
    let chunks = bytes.chunks(65_535).collect::<Vec<_>>();
    for (index, chunk) in chunks.iter().enumerate() {
        out.push(u8::from(index + 1 == chunks.len()));
        let length = u16::try_from(chunk.len()).expect("bounded");
        out.extend_from_slice(&length.to_le_bytes());
        out.extend_from_slice(&(!length).to_le_bytes());
        out.extend_from_slice(chunk);
    }
    out.extend_from_slice(&[0; 8]);
    out
}

fn base64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn utf16(text: &str, little: bool, bom: bool) -> Vec<u8> {
    let mut out = Vec::new();
    if bom {
        out.extend_from_slice(if little { &[0xff, 0xfe] } else { &[0xfe, 0xff] });
    }
    for unit in text.encode_utf16() {
        out.extend_from_slice(&if little {
            unit.to_le_bytes()
        } else {
            unit.to_be_bytes()
        });
    }
    out
}

fn planted(text: &str) -> Vec<u8> {
    text.replace('~', "").into_bytes()
}

fn refuses_topology(name: &str, bytes: &[u8]) {
    let findings = check_committed(name, bytes);
    assert!(
        findings
            .iter()
            .any(|f| f.code == FindingCode::CommittedCloudTopology),
        "{name}: {findings:?}"
    );
}

// req: END-026
#[test]
fn multi_node_endurance_finds_an_encoded_or_fragmentary_cloud_topology() {
    let cloud =
        String::from_utf8(canonical_bytes(&selftest::campaign_topology()).expect("serializes"))
            .expect("UTF-8");
    // Compressed, base64 as a whole file and as a JSON string value, both
    // nested, and UTF-16 with and without a byte-order mark.
    refuses_topology("release/evidence/run.log.gz", &gzip(cloud.as_bytes()));
    refuses_topology("docs/blob.txt", base64(cloud.as_bytes()).as_bytes());
    refuses_topology(
        "release/evidence/wrapped.json",
        serde_json::json!({"payload": base64(cloud.as_bytes())})
            .to_string()
            .as_bytes(),
    );
    refuses_topology(
        "release/evidence/wrapped.json",
        serde_json::json!({"payload": base64(&gzip(cloud.as_bytes()))})
            .to_string()
            .as_bytes(),
    );
    refuses_topology(
        "docs/blob.b64.gz",
        &gzip(base64(cloud.as_bytes()).as_bytes()),
    );
    for (little, bom) in [(true, true), (false, true), (true, false), (false, false)] {
        refuses_topology("docs/wide.txt", &utf16(&cloud, little, bom));
    }
    // TOML, and YAML without a slots key: found by their fields.
    refuses_topology(
        "fixtures/endurance/plan.toml",
        b"kind = \"cloud\"\n\n[[machines]]\nmachine = \"m1\"\n",
    );
    refuses_topology(
        "fixtures/endurance/plan.yaml",
        b"kind: cloud\nmachines:\n  - machine: m1\n    data_disk:\n      disk: d1\n",
    );
    // A cloud placement value, line-keyed or as a JSON fragment, whatever
    // the rest of the file holds.
    // The plants spell each key with a `~` the test removes, so this source
    // file does not itself commit a placement.
    refuses_topology("docs/notes.md", &planted("- data_~device: data\n"));
    refuses_topology(
        "docs/notes.toml",
        &planted("[machines.m1]\ndisk_~resource = \"test1-data\"\n"),
    );
    refuses_topology(
        "release/evidence/one-machine.json",
        &planted(
            r#"{"machine":"m1","~cloud":{"~resource":"test1","disk_~resource":"test1-data","~zone":"z","~address":"a","data_~device":"data"}}"#,
        ),
    );
    // Code naming the fields is not a placement.
    assert!(
        check_committed(
            "tests/code.rs",
            b"            data_device: \"data\".into(),\n disk_resource: format!(\"{x}-data\"),\n"
        )
        .is_empty()
    );
    // The local topology's machine fragments pass.
    let local = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/endurance/multi-node-topology-local-v1.json"),
    )
    .expect("the local fixture");
    assert!(
        check_committed(
            "fixtures/endurance/multi-node-topology-local-v1.json",
            &local
        )
        .is_empty()
    );
    // Every decode step is bounded: encodings nested past the bound and a
    // gzip file that does not decode each fail closed (a stream decoding
    // past its byte bound is refused in the decoder's own tests).
    let mut nested = cloud.clone();
    for _ in 0..6 {
        nested = base64(nested.as_bytes());
    }
    assert!(
        check_committed("docs/deep.txt", nested.as_bytes())
            .iter()
            .any(|f| f.code == FindingCode::Malformed),
        "nested past the bound"
    );
    let mut broken = gzip(cloud.as_bytes());
    broken.truncate(30);
    assert!(
        check_committed("docs/broken.gz", &broken)
            .iter()
            .any(|f| f.code == FindingCode::Malformed)
    );
}

// req: END-018
#[test]
fn multi_node_endurance_evidence_names_slots_only() {
    // Slot names and specifications pass.
    let shape = serde_json::to_value(selftest::campaign_topology().shape()).expect("value");
    let mut without_kind = shape.clone();
    without_kind["kind"] = serde_json::Value::String("local".into());
    assert!(scan(&without_kind).is_empty(), "{:?}", scan(&without_kind));
    for text in [
        "a1",
        "b2",
        "m5",
        "8 vCPU, AMD EPYC 9B14",
        "250 GiB",
        "riffdbd-ready",
    ] {
        assert_eq!(classify_text(text), None, "{text}");
    }
    for (text, class) in [
        ("192.0.2.10", DisclosureClass::Address),
        ("2001:db8::1", DisclosureClass::Address),
        ("https://example.com/x", DisclosureClass::Address),
        ("bench.example.com", DisclosureClass::Hostname),
        ("test3", DisclosureClass::ResourceName),
        ("us-central1-a", DisclosureClass::Zone),
        ("projects/some-project", DisclosureClass::ProjectOrAccount),
        ("Bearer abc", DisclosureClass::Credential),
        ("--config", DisclosureClass::ProcessArguments),
        ("line one\nline two", DisclosureClass::RawLog),
        ("/home/operator", DisclosureClass::HomePath),
        (
            "ghp_abcdefghijklmnopqrstuvwxyz0123456789",
            DisclosureClass::Credential,
        ),
        ("xoxp-1234567890-abcdefghij", DisclosureClass::Credential),
        ("AKIAABCDEFGHIJKLMNOP", DisclosureClass::Credential),
        ("1234567890123456789", DisclosureClass::ResourceName),
        ("sample-bench-293413", DisclosureClass::ProjectOrAccount),
        ("2026-11-28 10:00:00 ready", DisclosureClass::RawLog),
        (
            "sk-ant-api03-abcdefghijklmnopqrstuvwxyz",
            DisclosureClass::Credential,
        ),
        (
            "hvs.CAESIabcdefghijklmnopqrstuv",
            DisclosureClass::Credential,
        ),
        ("instance-1", DisclosureClass::ResourceName),
        ("instance-20261128-101500", DisclosureClass::ResourceName),
        ("test-2", DisclosureClass::ResourceName),
    ] {
        assert_eq!(classify_text(text), Some(class), "{text}");
    }
    // The first layer: every string of committed evidence has its field's
    // allowed shape, and a string under any other key is refused.
    let action = serde_json::json!({
        "schema": "riffdb.multi-node-endurance-action-result/v1",
        "action": "a1-sever",
        "kind": "sever",
        "links": ["a2-a1"],
        "evidence_sha256": "0".repeat(64),
        "witness": {
            "observation": riffdb_testkit_server::endurance::action::witness::SEVER_STALLED,
            "observed_ms": 1
        }
    });
    assert!(
        shape_findings(&action).is_empty(),
        "{:?}",
        shape_findings(&action)
    );
    for (pointer, planted) in [
        ("/action", "a1 sever"),
        ("/kind", "Sever"),
        ("/links/0", "zone-a/link"),
        ("/evidence_sha256", "ABC"),
        ("/witness/observation", "the follower at 192.0.2.10 stalled"),
        ("/schema", "riffdb.other/v1"),
    ] {
        let mut value = action.clone();
        *value.pointer_mut(pointer).expect("field") = serde_json::Value::String(planted.into());
        assert!(!shape_findings(&value).is_empty(), "{pointer}: {planted}");
    }
    let mut extra = action.clone();
    extra["note"] = serde_json::Value::String("anything".into());
    assert!(
        !shape_findings(&extra).is_empty(),
        "an unknown string field"
    );
    // Prose admits plain sentences, never an address, a path, or a token.
    for (detail, ok) in [
        ("phase ProfileA ended past its deadline", true),
        ("machine m1: the machine rebooted", true),
        ("relay at 192.0.2.10", false),
        ("primary on bench.example.com", false),
        ("see /home/operator", false),
        ("key ghp_abcdefghijklmnopqrstuvwxyz0123456789", false),
        ("instance 12345678901234567", false),
        // The closed vocabulary: workload names and values pass, free text
        // does not.
        (
            "gate_a: a0e0e0e0e0e0e0e00000000000000012 at 3 and at 4",
            true,
        ),
        ("idempotency key gate-gate_b-17: a lookup disagrees", true),
        ("profile A, 10 s to 20 s", true),
        ("the operator kevin approved this", false),
        ("machine m1 ran on the zone", false),
        ("the follower Bearer abc", false),
    ] {
        let value = serde_json::json!({"findings": [{"code": "malformed", "detail": detail}]});
        assert_eq!(shape_findings(&value).is_empty(), ok, "{detail}");
    }
    // Typed fields take only their real shapes.
    for (key, text, ok) in [
        ("error", "follower_mode", false),
        ("error", "made.up", false),
        ("element", "a0e0e0e0e0e0e0e0000000000000002a", true),
        ("element", "e1", false),
        ("element", "c0e0e0e0e0e0e0e0000000000000002a", false),
        ("idempotency_key", "gate-gate_a-12", true),
        ("idempotency_key", "gate-gate_a-x", false),
        ("idempotency_key", "idem-desk-e1", false),
        ("input_digest", &"0".repeat(64), true),
        ("token_sha256", &"0".repeat(64), false),
        ("password_digest", &"0".repeat(64), false),
        (
            "maintainer_approval",
            "maintainer, in session, 2027-01-15",
            true,
        ),
        (
            "maintainer_approval",
            "maintainer, in session, 2027-01-15: a third repeat after a host fault",
            true,
        ),
        (
            "maintainer_approval",
            "maintainer, in session, 2027-13-15",
            false,
        ),
        ("maintainer_approval", "approved by kevin", false),
        (
            "maintainer_approval",
            "maintainer, in session, 2027-01-15: see https://example.com",
            false,
        ),
    ] {
        let value = serde_json::json!({ key: text });
        assert_eq!(shape_findings(&value).is_empty(), ok, "{key}: {text}");
    }
    let registered = riffdb_testkit_server::history::classify::table();
    let code = registered.first().expect("a registered code").0;
    assert!(shape_findings(&serde_json::json!({ "error": code })).is_empty());
    // A read's numeric token sequence is not a credential; a token string is.
    assert!(scan(&serde_json::json!({"token_sequence": 12, "token": null})).is_empty());
    assert!(!scan(&serde_json::json!({"api_token": "anything"})).is_empty());
    let scratch = ScratchDir::new("multi-node-endurance-disclosure").expect("scratch");
    let ran = run_cases(scratch.path(), Some("END-018"));
    assert!(ran >= 9, "the END-018 cases ran: {ran}");
}

// req: END-018
#[test]
fn multi_node_endurance_vocabulary_covers_every_source_word() {
    // The prose vocabulary is generated from the sources that write
    // committed prose; a source gaining a word must regenerate it.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = std::process::Command::new(root.join("scripts/endurance-vocabulary"))
        .output()
        .expect("the generator runs");
    assert!(output.status.success(), "the generator failed");
    let committed =
        std::fs::read(root.join("crates/riffdb-testkit-server/src/endurance/vocabulary.rs"))
            .expect("the vocabulary");
    assert!(
        output.stdout == committed,
        "vocabulary.rs is stale: run ./scripts/endurance-vocabulary > crates/riffdb-testkit-server/src/endurance/vocabulary.rs"
    );
    let words = riffdb_testkit_server::endurance::vocabulary::WORDS;
    assert!(words.windows(2).all(|w| w[0] < w[1]), "sorted and unique");
    for denied in riffdb_testkit_server::endurance::vocabulary::DENIED {
        assert!(words.binary_search(denied).is_err(), "{denied}");
    }
}

#[test]
fn multi_node_endurance_validator_rejects_a_different_campaign() {
    let scratch = ScratchDir::new("multi-node-endurance-campaign").expect("scratch");
    let ran = run_cases(scratch.path(), Some("END-013"));
    assert!(ran >= 9, "the END-013 cases ran: {ran}");
}
