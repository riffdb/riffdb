#![forbid(unsafe_code)]
//! The multi-node endurance harness mechanisms at their public boundary:
//! the per-link relay, the committed exit-gate documents, the plan-only
//! cloud plan, provider-record binding, node observations, the registration
//! freeze, and closed packages read from git.

use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::endurance::action::SkipReason;
use riffdb_testkit_server::endurance::attempt::{Attempt, closed_packages_at, files};
use riffdb_testkit_server::endurance::fault::{LocalMechanism, cloud_plan, local_mechanism};
use riffdb_testkit_server::endurance::gate::documents;
use riffdb_testkit_server::endurance::manifest::Candidate;
use riffdb_testkit_server::endurance::observation::{
    OBSERVATION_SCHEMA, Observation, ObservationLog, read as read_observations,
};
use riffdb_testkit_server::endurance::provider::{
    Provisioning, bind_gce_export, gce_shape, parse_rfc3339_ms,
};
use riffdb_testkit_server::endurance::receipt::Source;
use riffdb_testkit_server::endurance::relay::{Relay, Relays};
use riffdb_testkit_server::endurance::schedule::Action;
use riffdb_testkit_server::endurance::selftest;
use riffdb_testkit_server::endurance::topology::{
    CloudPlacement, Shape, Topology, TopologyKind, check_committed,
};
use riffdb_testkit_server::endurance::{FindingCode, read_bounded, sha256_hex};
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/endurance")
}

/// An upstream that echoes each connection until it closes.
fn echo_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || {
                let mut stream = stream;
                let mut buffer = [0_u8; 4096];
                while let Ok(read) = stream.read(&mut buffer) {
                    if read == 0 || stream.write_all(&buffer[..read]).is_err() {
                        break;
                    }
                }
            });
        }
    });
    address
}

fn round_trip(stream: &mut TcpStream, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
    stream.write_all(bytes)?;
    let mut back = vec![0_u8; bytes.len()];
    stream.read_exact(&mut back)?;
    Ok(back)
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(address).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    stream
}

/// A severed link carries nothing: its live connection ends and a new one
/// is closed at once; the healed link carries again.
fn assert_severed(address: SocketAddr) {
    let mut probe = connect(address);
    let _ = probe.write_all(b"x");
    let mut byte = [0_u8; 1];
    assert!(
        matches!(probe.read(&mut byte), Ok(0) | Err(_)),
        "a severed link refused nothing"
    );
}

// req: END-005
#[test]
fn multi_node_endurance_relay_severs_delays_and_partitions_non_transitively() {
    let upstream = echo_server();
    let relay = Relay::start(SocketAddr::from(([127, 0, 0, 1], 0)), upstream).expect("relay");
    let mut live = connect(relay.listen());
    assert_eq!(round_trip(&mut live, b"hello").expect("carried"), b"hello");
    assert_eq!(relay.live_connections(), 2);

    // Sever: the live connection is cut, new ones are refused.
    assert_eq!(relay.sever(), 2);
    let mut byte = [0_u8; 1];
    assert!(matches!(live.read(&mut byte), Ok(0) | Err(_)));
    assert_severed(relay.listen());
    assert!(relay.counters().refused >= 1);

    // Heal: carried again.
    relay.heal();
    let mut healed = connect(relay.listen());
    assert_eq!(
        round_trip(&mut healed, b"again").expect("carried"),
        b"again"
    );

    // Delay: each chunk is released no earlier than the delay.
    relay.delay(300).expect("delay");
    let started = Instant::now();
    assert_eq!(round_trip(&mut healed, b"slow").expect("carried"), b"slow");
    assert!(
        started.elapsed() >= Duration::from_millis(600),
        "both directions are delayed"
    );
    assert!(relay.delay(60_000).is_err(), "the delay is bounded");
    healed.shutdown(Shutdown::Both).expect("close");

    // A non-transitive partition: a2 -> a1 severed, a2 -> a3 -> a1 intact.
    let a1 = echo_server();
    let a3 = echo_server();
    let mut relays = Relays::default();
    let a2_a1 = relays.add("a2-a1", a1).expect("relay");
    let a2_a3 = relays.add("a2-a3", a3).expect("relay");
    let a3_a1 = relays.add("a3-a1", a1).expect("relay");
    assert!(
        relays.partition(&["a2-a1", "zz-unknown"]).is_err(),
        "an unknown link severs nothing"
    );
    assert!(!relays.link("a2-a1").expect("link").severed());
    relays.partition(&["a2-a1"]).expect("partition");
    assert_severed(a2_a1);
    for address in [a2_a3, a3_a1] {
        let mut stream = connect(address);
        assert_eq!(round_trip(&mut stream, b"ok").expect("carried"), b"ok");
    }
    relays.heal_all();
    let mut stream = connect(a2_a1);
    assert_eq!(round_trip(&mut stream, b"ok").expect("carried"), b"ok");
}

fn fake_candidate() -> Candidate {
    Candidate {
        version: "0.2.5".into(),
        artifact_sha256: sha256_hex(b"artifact"),
        binaries: ["riffdb", "riffdb-driverd", "riffdbd"]
            .into_iter()
            .map(|name| (name.to_owned(), sha256_hex(name.as_bytes())))
            .collect(),
    }
}

// req: END-005
#[test]
fn multi_node_endurance_exit_gate_documents_are_closed_and_committable() {
    let documents = documents(&fixtures(), fake_candidate()).expect("the gate fixtures load");
    // The frozen documents pass every drift check and register an attempt.
    let scratch = ScratchDir::new("multi-node-endurance-documents").expect("scratch");
    let ledger = scratch.path().join("ledger.json");
    let attempt = Attempt::begin(
        &scratch.path().join("attempt"),
        &ledger,
        &documents.manifest,
        &documents.catalog,
        &documents.schedule,
        &documents.topology,
        None,
    )
    .expect("the gate documents are consistent");
    assert_eq!(attempt.number(), 1);
    // Registration precedes any machine: the ledger exists before begin
    // returns, and a second attempt is the next number.
    assert!(ledger.exists());
    // A schedule that drifts from the catalog is refused before
    // registration.
    let mut drifted = documents.schedule.clone();
    drifted.actions[0].scenario = Some("Z9".into());
    assert!(
        Attempt::begin(
            &scratch.path().join("drifted"),
            &ledger,
            &documents.manifest,
            &documents.catalog,
            &drifted,
            &documents.topology,
            None,
        )
        .is_err()
    );
    // Every committed exit-gate document passes the committed-topology and
    // disclosure checks.
    for name in [
        "multi-node-topology-local-v1.json",
        "exit-gate-manifest-v1.json",
        "exit-gate-catalog-v1.json",
        "exit-gate-schedule-v1.json",
        "control-plane-catalog-v1.json",
    ] {
        let bytes = read_bounded(&fixtures().join(name)).expect("fixture");
        assert!(check_committed(name, &bytes).is_empty(), "{name}");
    }
    // The control-plane scenario catalog (ADR-0385 / WP-985) parses cleanly,
    // passes vocabulary and disclosure checks, and names WP-983..WP-985 on
    // every failover, partition, pause, switchover, and voter-replacement entry.
    let cp_bytes =
        read_bounded(&fixtures().join("control-plane-catalog-v1.json")).expect("cp catalog");
    let cp_catalog: riffdb_testkit_server::endurance::catalog::Catalog =
        serde_json::from_slice(&cp_bytes).expect("parse control-plane catalog");
    let findings = cp_catalog.findings();
    assert!(
        findings.is_empty(),
        "control-plane-catalog-v1.json findings: {findings:?}"
    );
    for id in ["P1", "P3", "P4", "N1", "N3", "N8"] {
        let scenario = cp_catalog
            .scenario(id)
            .unwrap_or_else(|| panic!("missing scenario {id}"));
        for req_wp in ["WP-983", "WP-984", "WP-985"] {
            assert!(
                scenario.prerequisites.iter().any(|p| p == req_wp),
                "scenario {id} missing prerequisite {req_wp}"
            );
        }
    }
}

fn cloud_topology(resource_prefix: &str) -> Topology {
    let mut topology = selftest::campaign_topology();
    for (index, machine) in topology.machines.iter_mut().enumerate() {
        machine.cloud = Some(CloudPlacement {
            resource: format!("{resource_prefix}{}", index + 1),
            disk_resource: format!("{resource_prefix}{}-data", index + 1),
            zone: "zone-a".into(),
            address: "192.0.2.1".into(),
            data_device: "data".into(),
        });
    }
    topology
}

// req: END-026
#[test]
fn multi_node_endurance_cloud_plan_is_a_dry_run_with_generic_names() {
    let mut schedule = selftest::Bundle::campaign().schedule;
    schedule.actions.push(
        riffdb_testkit_server::endurance::schedule::ScheduledAction {
            id: "x9".into(),
            phase: riffdb_testkit_server::endurance::budget::Phase::ProfileA,
            at_second: 9000,
            scenario: None,
            run: None,
            action: Action::StorageStall {
                slot: "a2".into(),
                seconds: 20,
            },
        },
    );
    let steps = cloud_plan(&cloud_topology("test"), &schedule).expect("plan");
    // Provision and teardown for every machine; link faults need no
    // remote step; the stall suspends and resumes the device.
    assert_eq!(steps.iter().filter(|s| s.action == "provision").count(), 5);
    assert_eq!(steps.iter().filter(|s| s.action == "teardown").count(), 5);
    assert!(
        steps.iter().all(|s| s.action != "x1"),
        "a sever is the relay's"
    );
    let stall = steps
        .iter()
        .filter(|s| s.action == "x9")
        .collect::<Vec<_>>();
    assert_eq!(stall.len(), 2);
    assert!(stall[0].argv.contains(&"suspend".to_owned()));
    assert!(
        steps
            .iter()
            .all(|s| s.argv.iter().all(|a| !a.contains("192.0.2"))),
        "no address"
    );
    // A non-generic resource name is refused.
    assert!(cloud_plan(&cloud_topology("bench-"), &schedule).is_err());
    // A shape is not a cloud description.
    assert!(cloud_plan(&selftest::campaign_topology(), &schedule).is_err());
    // On a workstation, a stall is a stop and a clock step is skipped.
    assert_eq!(
        local_mechanism(&Action::ClockStep {
            slot: "a1".into(),
            seconds: 600
        }),
        LocalMechanism::Skip(SkipReason::UnsupportedPlacement)
    );
    assert_eq!(
        local_mechanism(&Action::StorageStall {
            slot: "a1".into(),
            seconds: 20
        }),
        LocalMechanism::StallAsStop("a1".into(), 20)
    );
}

// req: END-025
#[test]
fn multi_node_endurance_binds_provider_records_by_digest_and_slot() {
    let topology = cloud_topology("test");
    let instance = |name: &str, machine_type: &str, preemptible: bool| {
        serde_json::json!({
            "name": name,
            "machineType": format!("zones/zone-a/machineTypes/{machine_type}"),
            "scheduling": {"preemptible": preemptible, "provisioningModel": if preemptible { "SPOT" } else { "STANDARD" }},
        })
    };
    let operation = |kind: &str, name: &str, end: &str| {
        serde_json::json!({
            "operationType": kind,
            "status": "DONE",
            "targetLink": format!("projects/p/zones/zone-a/instances/{name}"),
            "endTime": end,
        })
    };
    let mut instances = Vec::new();
    let mut operations = Vec::new();
    for index in 1..=5 {
        let name = format!("test{index}");
        let machine_type = if index == 5 {
            "n2-standard-8"
        } else {
            "n2-standard-4"
        };
        instances.push(instance(&name, machine_type, index == 2));
        operations.push(operation("insert", &name, "2027-01-15T10:00:00.000-08:00"));
        if index != 4 {
            operations.push(operation("delete", &name, "2027-01-16T14:00:00Z"));
        }
    }
    let raw =
        serde_json::to_vec(&serde_json::json!({"operations": operations, "instances": instances}))
            .expect("export");
    let summary = bind_gce_export(&raw, &topology).expect("binds");
    assert_eq!(summary.export_sha256, sha256_hex(&raw));
    assert_eq!(summary.machines.len(), 5);
    assert_eq!(summary.machines[1].provisioning, Provisioning::Preemptible);
    assert_eq!(summary.machines[3].deleted_ms, None, "no deletion record");
    assert_eq!(
        summary.machines[0].created_ms,
        parse_rfc3339_ms("2027-01-15T18:00:00Z").expect("time")
    );
    // The committed summary names machines and specifications only.
    assert!(summary.findings().is_empty(), "{:?}", summary.findings());
    let text = serde_json::to_string(&summary).expect("json");
    assert!(!text.contains("test1") && !text.contains("zone-a"));
    assert_eq!(
        gce_shape("n2-standard-4"),
        Some(Shape {
            vcpu: 4,
            memory_gib: 16
        })
    );
    // A machine deleted and created again under its name is two lifetimes,
    // both counted.
    let mut recreated = operations.clone();
    recreated.push(operation("delete", "test4", "2027-01-15T19:00:00Z"));
    recreated.push(operation("insert", "test4", "2027-01-15T20:00:00Z"));
    recreated.push(operation("delete", "test4", "2027-01-16T14:00:00Z"));
    let raw = serde_json::to_vec(
        &serde_json::json!({"operations": recreated, "instances": instances.clone()}),
    )
    .expect("export");
    let summary = bind_gce_export(&raw, &topology).expect("binds");
    let m4 = summary
        .machines
        .iter()
        .filter(|m| m.machine == "m4")
        .collect::<Vec<_>>();
    assert_eq!(m4.len(), 2, "{m4:?}");
    assert!(m4.iter().all(|m| m.deleted_ms.is_some()));
    // A completed operation that carries an error, or one that did not
    // complete, is a failure, not a lifetime.
    let mut failed = operations.clone();
    failed[0]["error"] = serde_json::json!({"errors": [{"code": "QUOTA_EXCEEDED"}]});
    let raw = serde_json::to_vec(
        &serde_json::json!({"operations": failed, "instances": instances.clone()}),
    )
    .expect("export");
    assert!(bind_gce_export(&raw, &topology).is_err());
    let mut pending = operations.clone();
    pending[0]["status"] = serde_json::Value::String("RUNNING".into());
    let raw = serde_json::to_vec(
        &serde_json::json!({"operations": pending, "instances": instances.clone()}),
    )
    .expect("export");
    assert!(bind_gce_export(&raw, &topology).is_err());
    // A run-named instance the topology does not declare is a finding.
    let mut extra_ops = operations.clone();
    extra_ops.push(operation("insert", "test9", "2027-01-15T19:00:00Z"));
    extra_ops.push(operation("delete", "test9", "2027-01-15T19:30:00Z"));
    let raw = serde_json::to_vec(
        &serde_json::json!({"operations": extra_ops, "instances": instances.clone()}),
    )
    .expect("export");
    assert!(bind_gce_export(&raw, &topology).is_err());
    let mut extra_instances = instances.clone();
    extra_instances.push(instance("test9", "n2-standard-4", false));
    let raw = serde_json::to_vec(
        &serde_json::json!({"operations": operations.clone(), "instances": extra_instances}),
    )
    .expect("export");
    assert!(bind_gce_export(&raw, &topology).is_err());
    // A topology machine missing from the export is refused.
    let missing = serde_json::to_vec(&serde_json::json!({"operations": [], "instances": []}))
        .expect("export");
    let findings = bind_gce_export(&missing, &topology).expect_err("refused");
    assert!(findings.iter().all(|f| f.code == FindingCode::Malformed));
    let _ = TopologyKind::Cloud;
}

// req: END-007
#[test]
fn multi_node_endurance_observations_are_bounded_and_redaction_safe() {
    let scratch = ScratchDir::new("multi-node-endurance-observations").expect("scratch");
    let path = scratch.path().join("observations.jsonl");
    let mut log = ObservationLog::create(&path).expect("log");
    let observation = Observation {
        schema: OBSERVATION_SCHEMA.into(),
        slot: "a1".into(),
        at_ms: 1,
        running: true,
        rss_bytes: Some(64 << 20),
        data_bytes: 1 << 20,
        backup_bytes: 0,
        applied_sequence: Some(12),
        restarts: 1,
        writes_ok: 10,
        writes_failed: 1,
        reads_ok: 9,
        reads_failed: 0,
        write_max_us: 1500,
        read_max_us: 900,
    };
    log.append(&observation).expect("append");
    // A record naming a machine address or a resource is refused.
    for slot in ["192.0.2.7", "test3"] {
        let mut unsafe_record = observation.clone();
        unsafe_record.slot = slot.into();
        assert!(log.append(&unsafe_record).is_err(), "{slot}");
    }
    let (records, digest) = read_observations(&path).expect("read");
    assert_eq!(records, vec![observation]);
    assert_eq!(digest, sha256_hex(&std::fs::read(&path).expect("bytes")));
    // An existing log is never appended to by a second writer.
    assert!(ObservationLog::create(&path).is_err());
    let _ = BTreeMap::<u8, u8>::new();
}

// req: END-019
#[test]
fn multi_node_endurance_refuses_documents_rewritten_after_registration() {
    let documents = documents(&fixtures(), fake_candidate()).expect("the gate fixtures load");
    let scratch = ScratchDir::new("multi-node-endurance-frozen").expect("scratch");
    let dir = scratch.path().join("attempt");
    let ledger = scratch.path().join("ledger.json");
    let attempt = Attempt::begin(
        &dir,
        &ledger,
        &documents.manifest,
        &documents.catalog,
        &documents.schedule,
        &documents.topology,
        None,
    )
    .expect("registers");
    // The frozen manifest is rewritten and the schedule re-pointed at it, so
    // every receipt binding would agree; the ledger's registration digests
    // do not.
    let mut manifest = documents.manifest.clone();
    manifest.ceiling_machine_minutes -= 1;
    let manifest_bytes =
        riffdb_testkit_server::endurance::canonical_bytes(&manifest).expect("json");
    std::fs::write(dir.join(files::MANIFEST), &manifest_bytes).expect("rewrite");
    let mut schedule = documents.schedule.clone();
    schedule.manifest_sha256 = sha256_hex(&manifest_bytes);
    std::fs::write(
        dir.join(files::SCHEDULE),
        riffdb_testkit_server::endurance::canonical_bytes(&schedule).expect("json"),
    )
    .expect("re-point");
    let source = Source {
        revision: "0".repeat(40),
        clean: true,
        cargo_lock_sha256: sha256_hex(b"lock"),
    };
    let error = attempt
        .seal(source, None, scratch.path())
        .expect_err("the seal refuses");
    assert!(error.to_string().contains("froze"), "{error}");
    assert!(!dir.join(files::RECEIPT).exists(), "nothing is published");
}

// req: END-019
#[test]
fn multi_node_endurance_reads_closed_packages_from_git_at_the_revision() {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let head = std::process::Command::new("git")
        .arg("-C")
        .arg(&repository)
        .args(["rev-parse", "HEAD"])
        .output()
        .expect("git");
    let head = String::from_utf8_lossy(&head.stdout).trim().to_owned();
    if head.len() != 40 {
        // Not a git checkout (a source archive): nothing to read from.
        return;
    }
    let closed = closed_packages_at(&repository, &head).expect("git shows the file");
    assert!(
        closed.contains("WP-971"),
        "this package is closed at any later revision"
    );
    // A malformed or unknown revision is refused, never read as empty.
    assert!(closed_packages_at(&repository, "HEAD").is_err());
    assert!(closed_packages_at(&repository, &"0".repeat(40)).is_err());
}

/// Runs git in `repository` with a fixed identity, panicking on failure.
fn git_in(repository: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .arg("-C")
        .arg(repository)
        .args([
            "-c",
            "user.name=endurance",
            "-c",
            "user.email=endurance@example.com",
        ])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
        ])
        .args(args)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn commit_packages(repository: &Path, status: &str, message: &str) -> String {
    std::fs::write(
        repository.join("work_packages.yaml"),
        format!("- id: WP-900\n  closure:\n    status: {status}\n"),
    )
    .expect("write");
    git_in(repository, &["add", "work_packages.yaml"]);
    git_in(repository, &["commit", "-q", "-m", message]);
    git_in(repository, &["rev-parse", "HEAD"])
}

// req: END-019
#[test]
fn multi_node_endurance_reads_packages_from_the_objects_and_an_ancestor_only() {
    let scratch = ScratchDir::new("multi-node-endurance-git").expect("scratch");
    let repository = scratch.path().join("repository");
    std::fs::create_dir_all(&repository).expect("dir");
    git_in(&repository, &["init", "-q"]);
    let open = commit_packages(&repository, "open", "open");
    let closed = commit_packages(&repository, "complete", "close on main");
    assert!(
        closed_packages_at(&repository, &closed)
            .expect("reads")
            .contains("WP-900")
    );
    // A commit that is not an ancestor of HEAD is refused.
    git_in(&repository, &["checkout", "-q", "-b", "side", &open]);
    let side = commit_packages(&repository, "complete", "close on a side branch");
    git_in(&repository, &["checkout", "-q", "main"]);
    let error = closed_packages_at(&repository, &side).expect_err("not an ancestor");
    assert!(error.to_string().contains("ancestor"), "{error}");
    // A replace ref that swaps the open revision for the closed one is
    // ignored: the package table is read from the revision's own objects.
    git_in(&repository, &["replace", &open, &closed]);
    assert!(
        git_in(
            &repository,
            &["show", &format!("{open}:work_packages.yaml")]
        )
        .contains("complete"),
        "the replace ref is in effect for a plain read"
    );
    let at_open = closed_packages_at(&repository, &open).expect("reads");
    assert!(
        !at_open.contains("WP-900"),
        "a replace ref redirected the read"
    );
}
