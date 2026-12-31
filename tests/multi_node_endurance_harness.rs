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

// req: END-005, END-006, END-008, REP-005, REP-006, REP-011, END-014
#[test]
fn multi_node_endurance_frozen_catalog_and_four_lap_schedule_validate() {
    use riffdb_testkit_server::endurance::budget::Phase;
    use riffdb_testkit_server::endurance::catalog::{Catalog, Family, closed_packages};
    use riffdb_testkit_server::endurance::disclosure::{scan, shape_findings};
    use riffdb_testkit_server::endurance::manifest::{CommitProfile, Manifest};
    use riffdb_testkit_server::endurance::schedule::{Schedule, ScheduledAction, required_runs};
    use riffdb_testkit_server::endurance::topology::ProfileId;
    use riffdb_testkit_server::endurance::{canonical_bytes, load};
    use std::collections::{BTreeMap, BTreeSet};

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let fx = fixtures();
    let wp_yaml = std::fs::read_to_string(root.join("work_packages.yaml")).expect("wp yaml");

    // 1. Frozen 57-scenario catalog checks.
    let catalog: Catalog = load::<Catalog>(&fx.join("campaign-catalog-v1.json"))
        .expect("campaign catalog")
        .document;
    assert_eq!(
        catalog.scenarios.len(),
        57,
        "catalog must hold all 57 scenarios"
    );
    let now_count = catalog
        .scenarios
        .iter()
        .filter(|s| s.prerequisites.is_empty())
        .count();
    assert_eq!(now_count, 14, "exactly 14 scenarios are marked now");
    let families: BTreeSet<Family> = catalog.scenarios.iter().map(|s| s.family).collect();
    assert_eq!(
        families.len(),
        11,
        "all 11 scenario families must be present"
    );
    assert!(
        catalog.findings().is_empty(),
        "catalog structural findings: {:?}",
        catalog.findings()
    );
    assert!(
        catalog
            .registered_prerequisite_findings(&wp_yaml)
            .is_empty(),
        "unregistered prerequisite: {:?}",
        catalog.registered_prerequisite_findings(&wp_yaml)
    );
    let catalog_val = serde_json::to_value(&catalog).expect("catalog json");
    assert!(
        shape_findings(&catalog_val).is_empty(),
        "catalog shape findings: {:?}",
        shape_findings(&catalog_val)
    );
    assert!(
        scan(&catalog_val).is_empty(),
        "catalog disclosure findings: {:?}",
        scan(&catalog_val)
    );

    // Closed-package reader recognizes both `complete` and `done`.
    let closed = closed_packages(&wp_yaml);
    for wp in [
        "WP-950", "WP-955", "WP-958", "WP-959", "WP-960", "WP-983", "WP-984", "WP-985",
    ] {
        assert!(closed.contains(wp), "{wp} must be recognized as closed");
    }

    // 2. Campaign manifest + 4-lap 24-hour schedule validation against a cloud topology.
    let local_topo: Topology = load::<Topology>(&fx.join("multi-node-topology-local-v1.json"))
        .expect("local topology")
        .document;
    let cloud_topo = cloud_topology("test");
    assert!(
        cloud_topo.campaign_findings().is_empty(),
        "cloud topology findings: {:?}",
        cloud_topo.campaign_findings()
    );

    let catalog_sha = sha256_hex(&canonical_bytes(&catalog).expect("canonical catalog"));
    let mut campaign_manifest: Manifest = load::<Manifest>(&fx.join("campaign-manifest-v1.json"))
        .expect("campaign manifest")
        .document;
    campaign_manifest.topology.shape_sha256 = cloud_topo.shape_sha256();
    let campaign_manifest_sha =
        sha256_hex(&canonical_bytes(&campaign_manifest).expect("canonical manifest"));
    assert!(
        campaign_manifest.findings(&cloud_topo).is_empty(),
        "campaign manifest findings: {:?}",
        campaign_manifest.findings(&cloud_topo)
    );

    let mut campaign_schedule: Schedule = load::<Schedule>(&fx.join("campaign-schedule-v1.json"))
        .expect("campaign schedule")
        .document;
    campaign_schedule.manifest_sha256 = campaign_manifest_sha.clone();
    let sched_findings = campaign_schedule.findings(
        &campaign_manifest,
        &campaign_manifest_sha,
        &catalog,
        &catalog_sha,
        &cloud_topo,
    );
    assert!(
        sched_findings.is_empty(),
        "campaign schedule findings: {sched_findings:?}"
    );
    // Every scenario appears with at least required_runs (2 for non-once-only, 1 for once-only).
    let mut runs_by_scenario: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
    for action in &campaign_schedule.actions {
        if let (Some(sc), Some(run)) = (action.scenario.as_deref(), action.run) {
            runs_by_scenario.entry(sc).or_default().insert(run);
        }
    }
    for scenario in &catalog.scenarios {
        let required = required_runs(&campaign_manifest, &catalog, &scenario.id);
        let actual = runs_by_scenario
            .get(scenario.id.as_str())
            .map_or(0, |r| u32::try_from(r.len()).unwrap_or(0));
        assert!(
            actual >= required,
            "scenario {} has {actual} runs in campaign schedule, needs >= {required}",
            scenario.id
        );
    }
    // Cloud plan renders cleanly for the entire 4-lap schedule.
    let plan = cloud_plan(&cloud_topo, &campaign_schedule).expect("campaign cloud plan");
    assert!(!plan.is_empty(), "cloud plan must emit remote steps");

    // 3. Shake-down manifests (both Standard and Hardened) + 57-scenario shake-down schedule.
    for (manifest_name, expected_profile_a) in [
        ("shake-down-manifest-v1.json", CommitProfile::Standard),
        (
            "shake-down-hardened-manifest-v1.json",
            CommitProfile::Hardened,
        ),
    ] {
        let manifest: Manifest = load::<Manifest>(&fx.join(manifest_name))
            .expect("shake-down manifest")
            .document;
        assert_eq!(
            manifest
                .profile(ProfileId::A)
                .expect("profile A")
                .commit_profile,
            expected_profile_a
        );
        assert_eq!(
            manifest
                .profile(ProfileId::B)
                .expect("profile B")
                .commit_profile,
            CommitProfile::Hardened
        );
        assert!(
            manifest.findings(&local_topo).is_empty(),
            "{manifest_name} findings: {:?}",
            manifest.findings(&local_topo)
        );
        let manifest_sha = sha256_hex(&canonical_bytes(&manifest).expect("canonical manifest"));
        let mut sd_schedule: Schedule = load::<Schedule>(&fx.join("shake-down-schedule-v1.json"))
            .expect("shake-down schedule")
            .document;
        sd_schedule.manifest_sha256 = manifest_sha.clone();
        let findings = sd_schedule.findings(
            &manifest,
            &manifest_sha,
            &catalog,
            &catalog_sha,
            &local_topo,
        );
        assert!(
            findings.is_empty(),
            "{manifest_name} schedule findings: {findings:?}"
        );
        // Every one of the 57 catalog scenarios is scheduled once.
        let scheduled_ids: BTreeSet<&str> = sd_schedule
            .actions
            .iter()
            .filter_map(|a| a.scenario.as_deref())
            .collect();
        assert_eq!(
            scheduled_ids.len(),
            57,
            "shake-down schedule covers all 57 scenarios"
        );
    }

    // 4. Negative schedule validation: overlap rejection, unhealed fault rejection,
    // and fault-free final 90 minutes enforcement.
    let mut overlapped = campaign_schedule.clone();
    overlapped.actions.push(ScheduledAction {
        id: "bad-overlap-1".into(),
        phase: Phase::ProfileB,
        at_second: 610,
        scenario: None,
        run: None,
        action: Action::Sever {
            link: "b2-b1".into(),
        },
    });
    overlapped
        .actions
        .sort_by_key(|a| (a.phase as u8, a.at_second));
    let overlap_findings = overlapped.findings(
        &campaign_manifest,
        &campaign_manifest_sha,
        &catalog,
        &catalog_sha,
        &cloud_topo,
    );
    assert!(
        overlap_findings
            .iter()
            .any(|f| f.detail.contains("overlaps fault")),
        "overlapping faults on same target must be rejected: {overlap_findings:?}"
    );

    let mut quiet_violation = campaign_schedule.clone();
    quiet_violation.actions.push(ScheduledAction {
        id: "bad-quiet-kill".into(),
        phase: Phase::ProfileA,
        at_second: 82_000,
        scenario: None,
        run: None,
        action: Action::Kill { slot: "a4".into() },
    });
    quiet_violation.actions.push(ScheduledAction {
        id: "bad-quiet-restart".into(),
        phase: Phase::ProfileA,
        at_second: 82_030,
        scenario: None,
        run: None,
        action: Action::Restart { slot: "a4".into() },
    });
    quiet_violation
        .actions
        .sort_by_key(|a| (a.phase as u8, a.at_second));
    let quiet_findings = quiet_violation.findings(
        &campaign_manifest,
        &campaign_manifest_sha,
        &catalog,
        &catalog_sha,
        &cloud_topo,
    );
    assert!(
        quiet_findings
            .iter()
            .any(|f| f.detail.contains("fault-free final 90 minutes")),
        "fault inside final 90 minutes must be rejected: {quiet_findings:?}"
    );

    // 5. Committed-file disclosure check: a valid campaign manifest (pairing
    // `topology.kind = "cloud"` with integer phase `machines`) is clean, while
    // a manifest that smuggles a cloud topology inside a string field is refused.
    let manifest_bytes =
        read_bounded(&fixtures().join("campaign-manifest-v1.json")).expect("read manifest bytes");
    let committed_findings = riffdb_testkit_server::endurance::topology::check_committed(
        "fixtures/endurance/campaign-manifest-v1.json",
        &manifest_bytes,
    );
    assert!(
        committed_findings.is_empty(),
        "valid campaign manifest must pass check_committed: {committed_findings:?}"
    );
    let mut smuggled = campaign_manifest.clone();
    smuggled.checker = concat!(
        r#"{"schema":"riffdb.multi-node-endurance-topology/v1","kind":"cl"#,
        r#"oud","machines":[],"slots":[],"links":[]}"#
    )
    .into();
    let smuggled_bytes = serde_json::to_vec_pretty(&smuggled).expect("encode smuggled manifest");
    let smuggled_findings = riffdb_testkit_server::endurance::topology::check_committed(
        "fixtures/endurance/campaign-manifest-v1.json",
        &smuggled_bytes,
    );
    assert!(
        !smuggled_findings.is_empty(),
        "cloud topology smuggled inside a manifest string must be refused"
    );
}

// req: END-005, END-006, END-008, REP-005, REP-006, REP-011, END-014, END-023
#[test]
fn multi_node_shake_down_subset_passes_on_local_containers() {
    use riffdb_testkit_server::endurance::catalog::{Catalog, Family};
    use riffdb_testkit_server::endurance::disclosure::{scan, shape_findings};
    use riffdb_testkit_server::endurance::gate::{GateConfig, ShakeDownConfig, run_shake_down};
    use riffdb_testkit_server::endurance::validate::{Classification, PartialCause};
    use riffdb_testkit_server::endurance::{FindingCode, load};
    use std::collections::BTreeSet;
    use std::process::Command;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target"));
    let binaries = target_dir.join("debug");
    for name in ["riffdb", "riffdbd", "riffdb-driverd"] {
        if !binaries.join(name).is_file() {
            let status = Command::new("cargo")
                .args([
                    "build",
                    "--locked",
                    "--quiet",
                    "-p",
                    "riffdb-cli",
                    "-p",
                    "riffdb-server",
                    "-p",
                    "riffdb-driver-host",
                    "--bins",
                ])
                .current_dir(&root)
                .status()
                .expect("build local binaries for shake-down subset");
            assert!(
                status.success(),
                "cargo build for shake-down binaries failed"
            );
            break;
        }
    }

    let head = git_in(&root, &["rev-parse", "HEAD"]);
    let lock = read_bounded(&root.join("Cargo.lock")).expect("read Cargo.lock");
    let scratch = ScratchDir::new("multi-node-shakedown-subset").expect("scratch");
    let work = scratch.path().join("run");

    // Verify subset catalog covers all 11 scenario families before running.
    let subset_catalog: Catalog =
        load::<Catalog>(&fixtures().join("shake-down-subset-catalog-v1.json"))
            .expect("subset catalog")
            .document;
    let families: BTreeSet<Family> = subset_catalog.scenarios.iter().map(|s| s.family).collect();
    assert_eq!(
        families.len(),
        11,
        "subset catalog must cover all 11 families"
    );

    let config = ShakeDownConfig {
        gate: GateConfig {
            repository: root.clone(),
            binaries,
            fixtures: fixtures(),
            work: work.clone(),
            source: Source {
                revision: head.clone(),
                clean: true,
                cargo_lock_sha256: sha256_hex(&lock),
            },
        },
        manifest: PathBuf::from("shake-down-subset-manifest-v1.json"),
        catalog: PathBuf::from("shake-down-subset-catalog-v1.json"),
        schedule: PathBuf::from("shake-down-subset-schedule-v1.json"),
        require_build_revision: false,
    };

    let verdict = run_shake_down(&config).expect("local container shake-down subset runs");
    assert!(
        verdict
            .history
            .as_ref()
            .is_some_and(|h| h.passed && h.first_violation.is_none()),
        "history oracle must pass cleanly: {:?}\nfindings: {:?}",
        verdict.history,
        verdict.findings
    );
    // While projection-successor prerequisites (WP-991..WP-994) remain open on U1,
    // the validator must classify the receipt Partial(PrerequisiteOpen); once they
    // close, it classifies ShakeDown. Never Failed, Interrupted, InvalidHost,
    // OverBudget, or Partial(Other).
    let closed = closed_packages_at(&root, &head).expect("closed packages");
    let u1_open = subset_catalog
        .scenario("U1")
        .expect("U1")
        .prerequisites
        .iter()
        .any(|p| !closed.contains(p));
    if u1_open {
        assert_eq!(
            verdict.class,
            Some(Classification::Partial),
            "expected Partial while U1 prerequisites are open: {:?}",
            verdict.findings
        );
        assert_eq!(
            verdict.partial_cause,
            Some(PartialCause::PrerequisiteOpen),
            "expected PrerequisiteOpen cause only: {:?}",
            verdict.findings
        );
        assert!(
            verdict
                .findings
                .iter()
                .all(|f| f.code == FindingCode::PrerequisiteOpen),
            "only PrerequisiteOpen findings are permitted: {:?}",
            verdict.findings
        );
    } else {
        assert_eq!(
            verdict.class,
            Some(Classification::ShakeDown),
            "expected ShakeDown once all prerequisites close: {:?}",
            verdict.findings
        );
    }

    // Every runnable scenario ran with its witness; N6 skipped on container placement;
    // U1 skipped on open prerequisite when open.
    for cov in &verdict.coverage {
        if cov.id == "U1" && u1_open {
            assert_eq!(
                cov.skipped_prerequisite, 1,
                "U1 must be skipped PrerequisiteOpen"
            );
        } else if cov.id == "N6" {
            assert_eq!(
                cov.skipped_other, 1,
                "N6 must be listed skipped on local containers"
            );
        } else {
            assert!(
                cov.runs >= 1 && cov.witnessed == cov.runs,
                "scenario {} must run and record its witness: {cov:?}",
                cov.id
            );
        }
    }

    // Committed-evidence redaction checks pass on the emitted receipt and action results.
    let receipt_val: serde_json::Value = serde_json::from_slice(
        &read_bounded(&work.join("attempt/receipt.json")).expect("receipt bytes"),
    )
    .expect("receipt json");
    assert!(
        shape_findings(&receipt_val).is_empty(),
        "receipt shape findings: {:?}",
        shape_findings(&receipt_val)
    );
    assert!(
        scan(&receipt_val).is_empty(),
        "receipt disclosure findings: {:?}",
        scan(&receipt_val)
    );
}

// req: END-012, END-017, END-024
#[test]
fn release_tag_requires_a_qualifying_multi_node_endurance_receipt() {
    use riffdb_testkit_server::endurance::attempt::files as attempt_files;
    use riffdb_testkit_server::endurance::catalog::Catalog;
    use riffdb_testkit_server::endurance::freeze::{
        CAPACITY_PROBE_MS, CREATE_AND_PREFLIGHT_MS, FreezeInputs, PRE_MEASUREMENT_DEADLINE_MS,
        ReleaseCheckOptions, check_freeze, freeze_fit_projected_ms, verify_release_tag,
    };
    use riffdb_testkit_server::endurance::manifest::AttemptKind;
    use riffdb_testkit_server::endurance::provider::Provisioning;
    use riffdb_testkit_server::endurance::receipt::StopReason;
    use riffdb_testkit_server::endurance::selftest::Bundle;
    use riffdb_testkit_server::endurance::topology::TopologyKind;
    use riffdb_testkit_server::endurance::validate::{Classification, PartialCause};
    use riffdb_testkit_server::endurance::{FindingCode, load};
    use riffdb_testkit_server::history::record::Record;
    use std::fs;
    use std::process::Command;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let head = git_in(&root, &["rev-parse", "HEAD"]);
    let lock_bytes = read_bounded(&root.join("Cargo.lock")).expect("read Cargo.lock");
    let lock_sha = sha256_hex(&lock_bytes);
    let scratch = ScratchDir::new("multi-node-release-gate").expect("scratch");

    // Helper: build a qualifying campaign bundle bound to HEAD, Cargo.lock, and version 0.3.0.
    let make_campaign = || -> (Bundle, Bundle) {
        let mut campaign = Bundle::campaign();
        campaign.manifest.release_candidate.version = "0.3.0".into();
        campaign.receipt.candidate = campaign.manifest.release_candidate.clone();
        campaign.receipt.attempt = 2;
        campaign.ledger.entries[0].attempt = 2;
        campaign.receipt.source = Source {
            revision: head.clone(),
            clean: true,
            cargo_lock_sha256: lock_sha.clone(),
        };
        // Every scenario prerequisite in selftest::Bundle::campaign is closed at HEAD (WP-971..WP-974).
        let mut sd = Bundle::campaign();
        sd.topology.kind = TopologyKind::Local;
        for m in &mut sd.topology.machines {
            m.cloud = None;
        }
        sd.manifest.kind = AttemptKind::ShakeDown;
        sd.manifest.release_candidate = campaign.manifest.release_candidate.clone();
        sd.provider.provider = riffdb_testkit_server::endurance::provider::ProviderKind::Local;
        for m in &mut sd.provider.machines {
            m.provisioning = Provisioning::Local;
        }
        sd.receipt.kind = AttemptKind::ShakeDown;
        sd.receipt.attempt = 1;
        sd.receipt.shake_down_receipt_sha256 = None;
        sd.receipt.candidate = campaign.manifest.release_candidate.clone();
        sd.receipt.source = campaign.receipt.source.clone();
        sd.ledger.entries[0].attempt = 1;
        sd.ledger.entries[0].registered_ms -= 1_000;
        sd.ledger.entries[0].kind = AttemptKind::ShakeDown;
        sd.ledger.entries[0].candidate_sha256 =
            campaign.manifest.release_candidate.artifact_sha256.clone();
        sd.ledger.entries[0].outcome =
            Some(riffdb_testkit_server::endurance::ledger::LedgerOutcome {
                class: Classification::ShakeDown,
                partial_cause: None,
            });
        (campaign, sd)
    };

    // 1. Pre-0.3.0 tags do not require a multi-node endurance receipt.
    let pre_030 = verify_release_tag(&ReleaseCheckOptions {
        release_tag: "v0.2.5",
        repository: &root,
        evidence_dir: &scratch.path().join("absent"),
        ledger: &scratch.path().join("absent/ledger.json"),
        history_dir: None,
        expected_artifact_sha256: None,
        expected_binaries_dir: None,
        require_clean_product_diff: true,
    })
    .expect("v0.2.5 check");
    assert!(!pre_030.required && pre_030.passed);

    // 2. Missing receipt for v0.3.0 is refused fail-closed.
    let missing = verify_release_tag(&ReleaseCheckOptions {
        release_tag: "v0.3.0",
        repository: &root,
        evidence_dir: &scratch.path().join("missing"),
        ledger: &scratch.path().join("missing/ledger.json"),
        history_dir: None,
        expected_artifact_sha256: None,
        expected_binaries_dir: None,
        require_clean_product_diff: true,
    })
    .expect("missing check");
    assert!(
        missing.required && !missing.passed,
        "missing receipt must fail: {missing:?}"
    );

    // 3. Qualifying receipt bound to exact v0.3.0 artifact passes BOTH with raw history
    //    and in committed-summary mode (without raw multi-GB history files in git).
    let (mut qual, mut sd) = make_campaign();
    let qual_dir = scratch.path().join("qualifying");
    let qual_ledger = qual_dir.join("ledger.json");
    qual.materialize_attempt(
        &qual_dir,
        &qual_ledger,
        Some(&mut sd),
        Some((Classification::Qualifying, None)),
    )
    .expect("materialize qualifying");
    let expected_artifact = qual.manifest.release_candidate.artifact_sha256.clone();

    let qual_raw = verify_release_tag(&ReleaseCheckOptions {
        release_tag: "v0.3.0",
        repository: &root,
        evidence_dir: &qual_dir,
        ledger: &qual_ledger,
        history_dir: None,
        expected_artifact_sha256: Some(&expected_artifact),
        expected_binaries_dir: None,
        require_clean_product_diff: true,
    })
    .expect("qualifying raw check");
    assert!(
        qual_raw.passed
            && qual_raw.verified_raw_history
            && qual_raw.classification == Some(Classification::Qualifying),
        "qualifying receipt with raw history must pass: {qual_raw:?}"
    );

    // Copy to a committed-summary directory without raw `history/` and verify it still passes.
    let summary_dir = scratch.path().join("qualifying-summary");
    fs::create_dir_all(summary_dir.join(attempt_files::SHAKE_DOWN)).expect("mkdir summary");
    for name in [
        attempt_files::MANIFEST,
        attempt_files::CATALOG,
        attempt_files::SCHEDULE,
        attempt_files::TOPOLOGY_SHAPE,
        attempt_files::PROVIDER,
        attempt_files::ACTIONS,
        attempt_files::OBSERVATIONS,
        attempt_files::RECEIPT,
        "ledger.json",
    ] {
        fs::copy(qual_dir.join(name), summary_dir.join(name)).expect("copy summary file");
        if name != "ledger.json" {
            fs::copy(
                qual_dir.join(attempt_files::SHAKE_DOWN).join(name),
                summary_dir.join(attempt_files::SHAKE_DOWN).join(name),
            )
            .expect("copy shake-down file");
        }
    }
    let qual_summary = verify_release_tag(&ReleaseCheckOptions {
        release_tag: "v0.3.0",
        repository: &root,
        evidence_dir: &summary_dir,
        ledger: &summary_dir.join("ledger.json"),
        history_dir: None,
        expected_artifact_sha256: Some(&expected_artifact),
        expected_binaries_dir: None,
        require_clean_product_diff: true,
    })
    .expect("qualifying summary check");
    assert!(
        qual_summary.passed
            && !qual_summary.verified_raw_history
            && qual_summary.classification == Some(Classification::Qualifying),
        "qualifying committed-summary receipt must pass: {qual_summary:?}"
    );

    // 4. Receipt bound to another artifact digest is refused.
    let wrong_artifact = sha256_hex(b"different-release-artifact");
    let wrong_art_res = verify_release_tag(&ReleaseCheckOptions {
        release_tag: "v0.3.0",
        repository: &root,
        evidence_dir: &qual_dir,
        ledger: &qual_ledger,
        history_dir: None,
        expected_artifact_sha256: Some(&wrong_artifact),
        expected_binaries_dir: None,
        require_clean_product_diff: true,
    })
    .expect("wrong artifact check");
    assert!(
        !wrong_art_res.passed
            && wrong_art_res
                .findings
                .iter()
                .any(|f| f.code == FindingCode::DigestMismatch),
        "receipt bound to another artifact must be refused: {wrong_art_res:?}"
    );

    // 5. Every non-qualifying class is refused:
    //    shake_down, partial(other), partial(prerequisite_open), failed (including oracle violation
    //    inside host-invalid window & END-017 overflowed latency), invalid_host, interrupted, over_budget.
    let reject_case = |label: &str,
                       expected_class: Classification,
                       expected_cause: Option<PartialCause>,
                       mutate: &dyn Fn(&mut Bundle)| {
        let (mut b, mut b_sd) = make_campaign();
        mutate(&mut b);
        let dir = scratch.path().join(label);
        let ledger = dir.join("ledger.json");
        let sd_opt = if b.manifest.kind == AttemptKind::Campaign {
            Some(&mut b_sd)
        } else {
            None
        };
        b.materialize_attempt(
            &dir,
            &ledger,
            sd_opt,
            Some((expected_class, expected_cause)),
        )
        .unwrap_or_else(|e| panic!("materialize {label}: {e}"));
        let verdict = verify_release_tag(&ReleaseCheckOptions {
            release_tag: "v0.3.0",
            repository: &root,
            evidence_dir: &dir,
            ledger: &ledger,
            history_dir: None,
            expected_artifact_sha256: None,
            expected_binaries_dir: None,
            require_clean_product_diff: true,
        })
        .expect("verify non-qualifying");
        assert!(
            !verdict.passed && verdict.classification == Some(expected_class),
            "case {label} must be refused with class {expected_class:?}: {verdict:?}"
        );
    };

    reject_case("class-shakedown", Classification::ShakeDown, None, &|b| {
        b.topology.kind = TopologyKind::Local;
        for m in &mut b.topology.machines {
            m.cloud = None;
        }
        b.manifest.kind = AttemptKind::ShakeDown;
        b.provider.provider = riffdb_testkit_server::endurance::provider::ProviderKind::Local;
        for m in &mut b.provider.machines {
            m.provisioning = Provisioning::Local;
        }
        b.receipt.kind = AttemptKind::ShakeDown;
        b.receipt.attempt = 1;
        b.receipt.shake_down_receipt_sha256 = None;
        b.ledger.entries[0].attempt = 1;
        b.ledger.entries[0].kind = AttemptKind::ShakeDown;
    });
    reject_case(
        "class-partial-other",
        Classification::Partial,
        Some(PartialCause::Other),
        &|b| {
            b.actions[0].witness = None;
        },
    );
    reject_case(
        "class-partial-prereq",
        Classification::Partial,
        Some(PartialCause::PrerequisiteOpen),
        &|b| {
            // Use a registered, permanently non-closed (superseded) WP identifier
            // so this refusal test remains valid after WP-975 itself closes.
            b.catalog.scenarios[0].prerequisites.push("WP-786".into());
        },
    );
    reject_case(
        "class-invalid-host",
        Classification::InvalidHost,
        None,
        &|b| {
            b.provider.machines[0].provisioning = Provisioning::Preemptible;
        },
    );
    reject_case(
        "class-interrupted",
        Classification::Interrupted,
        None,
        &|b| {
            let end = b.receipt.phases[1].started_ms + 60_000;
            b.receipt.stop = Some(riffdb_testkit_server::endurance::receipt::Stop {
                reason: StopReason::CapacityProbe,
                phase: riffdb_testkit_server::endurance::budget::Phase::ProfileA,
                at_ms: end,
            });
        },
    );
    reject_case(
        "class-over-budget",
        Classification::OverBudget,
        None,
        &|b| {
            b.provider.machines[0].deleted_ms = None;
        },
    );
    // END-012 + END-017: an oracle violation (overflowed latency > 120s) classifies `Failed`
    // even when the host is also invalid, and is refused by the release gate.
    reject_case(
        "class-failed-end017-with-invalid-host",
        Classification::Failed,
        None,
        &|b| {
            b.provider.machines[0].provisioning = Provisioning::Preemptible;
            if let Some(Record::Read(r)) = b.history[0]
                .iter_mut()
                .find(|r| matches!(r, Record::Read(_)))
            {
                r.invoke_ns = r.return_ns.saturating_sub(121_000_000_000);
            }
        },
    );

    // 6. CLI `multi-node-endurance check-release` and `scripts/check-version-topology --release-tag v0.3.0`
    //    must fail closed when no v0.3.0 qualifying receipt is committed yet.
    let script_out = Command::new("python3")
        .args([
            root.join("scripts/check-version-topology")
                .to_str()
                .expect("utf8"),
            "--release-tag",
            "v0.3.0",
            "--endurance-evidence-dir",
            scratch.path().join("missing").to_str().expect("utf8"),
        ])
        .current_dir(&root)
        .output()
        .expect("run check-version-topology");
    assert!(
        !script_out.status.success(),
        "check-version-topology --release-tag v0.3.0 must fail without a qualifying receipt"
    );

    // Patch releases (e.g. v0.3.1) inherit the committed minor-series v0.3.0 qualifying
    // receipt while new minor releases (v0.4.0) and cross-series receipts still fail closed.
    let v030_dir = root.join("release/evidence/multi-node-endurance/v0.3.0");
    if v030_dir.join(files::RECEIPT).exists() {
        assert_eq!(
            riffdb_testkit_server::endurance::freeze::resolve_release_evidence_dir(&root, "v0.3.1"),
            v030_dir
        );
        assert_eq!(
            riffdb_testkit_server::endurance::freeze::resolve_release_evidence_dir(&root, "v0.4.0"),
            root.join("release/evidence/multi-node-endurance/v0.4.0")
        );
        let patch_verdict = verify_release_tag(&ReleaseCheckOptions {
            release_tag: "v0.3.1",
            repository: &root,
            evidence_dir: &v030_dir,
            ledger: &v030_dir.join("ledger.json"),
            history_dir: None,
            expected_artifact_sha256: None,
            expected_binaries_dir: None,
            require_clean_product_diff: false,
        })
        .expect("verify v0.3.1 against committed v0.3.0 receipt");
        assert!(
            patch_verdict.passed,
            "v0.3.1 must inherit committed v0.3.0 qualifying receipt: {patch_verdict:?}"
        );
        let wrong_series = verify_release_tag(&ReleaseCheckOptions {
            release_tag: "v0.4.1",
            repository: &root,
            evidence_dir: &v030_dir,
            ledger: &v030_dir.join("ledger.json"),
            history_dir: None,
            expected_artifact_sha256: None,
            expected_binaries_dir: None,
            require_clean_product_diff: false,
        })
        .expect("verify v0.4.1 against v0.3.0 receipt");
        assert!(
            !wrong_series.passed
                && wrong_series
                    .findings
                    .iter()
                    .any(|f| f.code == FindingCode::Drift),
            "v0.4.1 must reject v0.3.0 receipt with Drift: {wrong_series:?}"
        );
        let new_minor = verify_release_tag(&ReleaseCheckOptions {
            release_tag: "v0.4.0",
            repository: &root,
            evidence_dir: &root.join("release/evidence/multi-node-endurance/v0.4.0"),
            ledger: &v030_dir.join("ledger.json"),
            history_dir: None,
            expected_artifact_sha256: None,
            expected_binaries_dir: None,
            require_clean_product_diff: false,
        })
        .expect("verify v0.4.0 without its own receipt");
        assert!(
            !new_minor.passed,
            "v0.4.0 must fail closed without a v0.4.0 qualifying receipt: {new_minor:?}"
        );
    }

    // 7. ADR-0385 decision 19 freeze-fit gate & catalog prerequisite parser (including WP-992).
    assert_eq!(
        freeze_fit_projected_ms(5_600_000),
        5_600_000 + 2_800_000 + CREATE_AND_PREFLIGHT_MS + CAPACITY_PROBE_MS
    );
    assert_eq!(
        freeze_fit_projected_ms(5_600_000),
        PRE_MEASUREMENT_DEADLINE_MS
    );
    assert!(freeze_fit_projected_ms(5_600_001) > PRE_MEASUREMENT_DEADLINE_MS);

    let wp_yaml = String::from_utf8(read_bounded(&root.join("work_packages.yaml")).expect("wp"))
        .expect("utf8");
    let closed_now = riffdb_testkit_server::endurance::catalog::closed_packages(&wp_yaml);
    for id in ["WP-991", "WP-992", "WP-993", "WP-994", "WP-974", "WP-985"] {
        assert!(
            closed_now.contains(id),
            "closed_packages must recognize closed prerequisite {id}"
        );
    }
    let full_catalog: Catalog = load::<Catalog>(&fixtures().join("campaign-catalog-v1.json"))
        .expect("full catalog")
        .document;
    for scenario in &full_catalog.scenarios {
        for prereq in &scenario.prerequisites {
            assert!(
                closed_now.contains(prereq),
                "campaign catalog scenario {} prerequisite {prereq} must be closed",
                scenario.id
            );
        }
    }

    // Freeze check rejects over-bound pre-phase time and unregistered prerequisites,
    // and passes when all prerequisites are closed and projected time <= 3.0h.
    let (mut sd_only, _) = make_campaign();
    sd_only.topology.kind = TopologyKind::Local;
    for m in &mut sd_only.topology.machines {
        m.cloud = None;
    }
    sd_only.manifest.kind = AttemptKind::ShakeDown;
    sd_only.provider.provider = riffdb_testkit_server::endurance::provider::ProviderKind::Local;
    for m in &mut sd_only.provider.machines {
        m.provisioning = Provisioning::Local;
    }
    sd_only.receipt.kind = AttemptKind::ShakeDown;
    sd_only.receipt.attempt = 1;
    sd_only.receipt.shake_down_receipt_sha256 = None;
    sd_only.ledger.entries[0].attempt = 1;
    sd_only.ledger.entries[0].kind = AttemptKind::ShakeDown;
    let sd_verdict = sd_only
        .verdict(
            &scratch.path().join("freeze-sd"),
            Some((Classification::ShakeDown, None)),
        )
        .expect("sd verdict");
    let ok_freeze = check_freeze(&FreezeInputs {
        catalog: &sd_only.catalog,
        work_packages_yaml: &wp_yaml,
        measured_pre_phase_ms: 5_600_000,
        shake_down_verdict: &sd_verdict,
        shake_down_schedule: &sd_only.schedule,
        shake_down_actions: &sd_only.actions,
        shake_down_topology_kind: TopologyKind::Local,
        hardened_shake_down: None,
        calibration: None,
    });
    assert!(
        ok_freeze.allowed,
        "exact 3.0h ceiling must allow freeze: {ok_freeze:?}"
    );

    let slow_freeze = check_freeze(&FreezeInputs {
        catalog: &sd_only.catalog,
        work_packages_yaml: &wp_yaml,
        measured_pre_phase_ms: 5_600_001,
        shake_down_verdict: &sd_verdict,
        shake_down_schedule: &sd_only.schedule,
        shake_down_actions: &sd_only.actions,
        shake_down_topology_kind: TopologyKind::Local,
        hardened_shake_down: None,
        calibration: None,
    });
    assert!(
        !slow_freeze.allowed
            && slow_freeze
                .findings
                .iter()
                .any(|f| f.code == FindingCode::PhaseDeadlineMissed),
        "exceeding 3.0h freeze-fit sum must refuse freeze: {slow_freeze:?}"
    );

    let mut unreg_catalog = sd_only.catalog.clone();
    unreg_catalog.scenarios[0]
        .prerequisites
        .push("WP-9999".into());
    let unreg_freeze = check_freeze(&FreezeInputs {
        catalog: &unreg_catalog,
        work_packages_yaml: &wp_yaml,
        measured_pre_phase_ms: 1_000_000,
        shake_down_verdict: &sd_verdict,
        shake_down_schedule: &sd_only.schedule,
        shake_down_actions: &sd_only.actions,
        shake_down_topology_kind: TopologyKind::Local,
        hardened_shake_down: None,
        calibration: None,
    });
    assert!(
        !unreg_freeze.allowed
            && unreg_freeze
                .findings
                .iter()
                .any(|f| f.code == FindingCode::Malformed),
        "unregistered catalog prerequisite must refuse freeze: {unreg_freeze:?}"
    );
}

// req: END-005, END-006, REP-005, REP-006, REP-011
#[test]
#[ignore = "runs a 5-node control-plane + companion-DB container smoke over real release binaries"]
fn multi_node_control_plane_smoke_passes_on_local_containers() {
    use riffdb_testkit_server::endurance::budget::{Phase, PhaseBudget};
    use riffdb_testkit_server::endurance::catalog::{Catalog, Family, Scenario};
    use riffdb_testkit_server::endurance::gate::{GateConfig, ShakeDownConfig, run_shake_down};
    use riffdb_testkit_server::endurance::manifest::{
        Acknowledgement, AttemptKind, CommitProfile, DatabaseBinding, HISTORY_STEPS, HistoryPhase,
        Manifest, ProfilePolicy, TopologyBinding,
    };
    use riffdb_testkit_server::endurance::schedule::{
        Action, OperatorOp, Schedule, ScheduledAction,
    };
    use riffdb_testkit_server::endurance::topology::{ProfileId, Topology, TopologyKind};
    use riffdb_testkit_server::endurance::validate::Classification;
    use riffdb_testkit_server::endurance::{
        CATALOG_SCHEMA, MANIFEST_SCHEMA, SCHEDULE_SCHEMA, canonical_bytes, load, sha256_hex,
        write_durably,
    };
    use std::fs;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target"));
    let binaries = target_dir.join("release");
    for name in ["riffdb", "riffdbd", "riffdb-driverd"] {
        assert!(
            binaries.join(name).is_file(),
            "release binary {name} must exist in {}",
            binaries.display()
        );
    }

    let head = git_in(&root, &["rev-parse", "HEAD"]);
    let lock = read_bounded(&root.join("Cargo.lock")).expect("read Cargo.lock");
    let scratch = ScratchDir::new("multi-node-cp-smoke").expect("scratch");
    let fx = scratch.path().join("fixtures");
    fs::create_dir_all(&fx).expect("fixtures dir");
    fs::copy(
        fixtures().join("multi-node-topology-local-v1.json"),
        fx.join("multi-node-topology-local-v1.json"),
    )
    .expect("copy local topology");
    let topo: Topology = load(&fx.join("multi-node-topology-local-v1.json"))
        .expect("local topo")
        .document;

    let catalog = Catalog {
        schema: CATALOG_SCHEMA.into(),
        scenarios: vec![
            Scenario {
                id: "U1".into(),
                family: Family::History,
                profile: ProfileId::A,
                timing: "pre-measurement".into(),
                prerequisites: vec![],
                witness: "history pre-phase completed".into(),
                once_only: true,
            },
            Scenario {
                id: "U2".into(),
                family: Family::History,
                profile: ProfileId::A,
                timing: "pre-measurement".into(),
                prerequisites: vec![],
                witness: "older peer refused".into(),
                once_only: true,
            },
            Scenario {
                id: "U3".into(),
                family: Family::History,
                profile: ProfileId::A,
                timing: "pre-measurement".into(),
                prerequisites: vec![],
                witness: "history oracle verified".into(),
                once_only: true,
            },
            Scenario {
                id: "P1".into(),
                family: Family::Promotion,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "lossless switchover reattached".into(),
                once_only: false,
            },
            Scenario {
                id: "P3".into(),
                family: Family::Promotion,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "live voter replaced".into(),
                once_only: false,
            },
            Scenario {
                id: "P4".into(),
                family: Family::Promotion,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "dead voter replaced".into(),
                once_only: false,
            },
            Scenario {
                id: "N1".into(),
                family: Family::Network,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "primary isolated and healed".into(),
                once_only: false,
            },
            Scenario {
                id: "H4".into(),
                family: Family::HostedMcp,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "hosted MCP re-established after failover".into(),
                once_only: false,
            },
            Scenario {
                id: "K1".into(),
                family: Family::Process,
                profile: ProfileId::A,
                timing: "profile A".into(),
                prerequisites: vec![],
                witness: "primary killed and restarted".into(),
                once_only: false,
            },
        ],
    };
    let catalog_bytes = canonical_bytes(&catalog).expect("catalog bytes");
    let catalog_sha = sha256_hex(&catalog_bytes);
    write_durably(&fx.join("cp-smoke-catalog.json"), &catalog_bytes).expect("write catalog");

    let manifest = Manifest {
        schema: MANIFEST_SCHEMA.into(),
        kind: AttemptKind::ShakeDown,
        release_candidate: riffdb_testkit_server::endurance::gate::candidate(&binaries)
            .expect("candidate"),
        topology: TopologyBinding {
            kind: TopologyKind::Local,
            shape_sha256: topo.shape_sha256(),
        },
        profiles: vec![
            ProfilePolicy {
                profile: ProfileId::A,
                primary: "a1".into(),
                voters: vec!["a1".into(), "a2".into(), "a3".into()],
                followers: vec!["a4".into(), "a5".into()],
                commit_profile: CommitProfile::Standard,
                commit_acknowledgement: Acknowledgement::Quorum,
                quorum_ack_followers: 1,
                auto_failover: true,
                control_plane: true,
                measured_minutes: 1,
                measured_seconds: Some(60),
                max_operation_gap_seconds: 30,
                min_commands_per_hour: 60,
                min_reads_per_hour: 60,
            },
            ProfilePolicy {
                profile: ProfileId::B,
                primary: "b1".into(),
                voters: vec![],
                followers: vec!["b2".into()],
                commit_profile: CommitProfile::Hardened,
                commit_acknowledgement: Acknowledgement::Local,
                quorum_ack_followers: 0,
                auto_failover: false,
                control_plane: false,
                measured_minutes: 1,
                measured_seconds: Some(15),
                max_operation_gap_seconds: 30,
                min_commands_per_hour: 60,
                min_reads_per_hour: 60,
            },
        ],
        databases: vec![
            DatabaseBinding {
                database: "desk".into(),
                profile: ProfileId::A,
            },
            DatabaseBinding {
                database: "orders".into(),
                profile: ProfileId::A,
            },
            DatabaseBinding {
                database: "wide".into(),
                profile: ProfileId::A,
            },
            DatabaseBinding {
                database: "desk_b".into(),
                profile: ProfileId::B,
            },
        ],
        history_phase: Some(HistoryPhase {
            operation_count: 100,
            steps: HISTORY_STEPS.to_vec(),
        }),
        phases: vec![
            PhaseBudget {
                phase: Phase::PreMeasurement,
                machines: 5,
                minutes: 5,
            },
            PhaseBudget {
                phase: Phase::ProfileA,
                machines: 5,
                minutes: 10,
            },
            PhaseBudget {
                phase: Phase::ProfileB,
                machines: 3,
                minutes: 5,
            },
        ],
        ceiling_machine_minutes: 120,
        catalog_sha256: catalog_sha.clone(),
        checker: riffdb_testkit_server::history::CHECKER.into(),
        checkpoint_bound_seconds: 60,
    };
    let manifest_bytes = canonical_bytes(&manifest).expect("manifest bytes");
    let manifest_sha = sha256_hex(&manifest_bytes);
    write_durably(&fx.join("cp-smoke-manifest.json"), &manifest_bytes).expect("write manifest");

    let schedule = Schedule {
        schema: SCHEDULE_SCHEMA.into(),
        manifest_sha256: manifest_sha,
        catalog_sha256: catalog_sha,
        seed: 97501,
        actions: vec![
            ScheduledAction {
                id: "cp01-u1".into(),
                phase: Phase::PreMeasurement,
                at_second: 1,
                scenario: Some("U1".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::HistoryPrePhase,
                },
            },
            ScheduledAction {
                id: "cp02-u2".into(),
                phase: Phase::PreMeasurement,
                at_second: 2,
                scenario: Some("U2".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::RejectOlderPeer,
                },
            },
            ScheduledAction {
                id: "cp03-u3".into(),
                phase: Phase::PreMeasurement,
                at_second: 3,
                scenario: Some("U3".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::VerifyHistoryOracle,
                },
            },
            ScheduledAction {
                id: "cp04-p1".into(),
                phase: Phase::ProfileA,
                at_second: 5,
                scenario: Some("P1".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::LosslessSwitchover,
                },
            },
            ScheduledAction {
                id: "cp05-p3".into(),
                phase: Phase::ProfileA,
                at_second: 15,
                scenario: Some("P3".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::ReplaceLiveVoter,
                },
            },
            ScheduledAction {
                id: "cp06-p4-kill".into(),
                phase: Phase::ProfileA,
                at_second: 25,
                scenario: Some("P4".into()),
                run: Some(1),
                action: Action::Kill { slot: "a3".into() },
            },
            ScheduledAction {
                id: "cp07-p4-rep".into(),
                phase: Phase::ProfileA,
                at_second: 28,
                scenario: Some("P4".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::ReplaceDeadVoter,
                },
            },
            ScheduledAction {
                id: "cp08-p4-rst".into(),
                phase: Phase::ProfileA,
                at_second: 32,
                scenario: Some("P4".into()),
                run: Some(1),
                action: Action::Restart { slot: "a3".into() },
            },
            ScheduledAction {
                id: "cp09-n1-part".into(),
                phase: Phase::ProfileA,
                at_second: 40,
                scenario: Some("N1".into()),
                run: Some(1),
                action: Action::Partition {
                    links: vec!["a2-a1".into(), "a3-a1".into()],
                },
            },
            ScheduledAction {
                id: "cp10-n1-heal".into(),
                phase: Phase::ProfileA,
                at_second: 45,
                scenario: Some("N1".into()),
                run: Some(1),
                action: Action::HealAll {},
            },
            ScheduledAction {
                id: "cp11-h4".into(),
                phase: Phase::ProfileA,
                at_second: 50,
                scenario: Some("H4".into()),
                run: Some(1),
                action: Action::Operator {
                    slot: "a1".into(),
                    database: "desk".into(),
                    op: OperatorOp::McpFailoverReestablish,
                },
            },
            ScheduledAction {
                id: "cp12-k1-kill".into(),
                phase: Phase::ProfileA,
                at_second: 55,
                scenario: Some("K1".into()),
                run: Some(1),
                action: Action::Kill { slot: "a1".into() },
            },
            ScheduledAction {
                id: "cp13-k1-rst".into(),
                phase: Phase::ProfileA,
                at_second: 58,
                scenario: Some("K1".into()),
                run: Some(1),
                action: Action::Restart { slot: "a1".into() },
            },
        ],
    };
    let schedule_bytes = canonical_bytes(&schedule).expect("schedule bytes");
    write_durably(&fx.join("cp-smoke-schedule.json"), &schedule_bytes).expect("write schedule");

    let config = ShakeDownConfig {
        gate: GateConfig {
            repository: root.clone(),
            binaries,
            fixtures: fx,
            work: scratch.path().join("run"),
            source: Source {
                revision: head,
                clean: true,
                cargo_lock_sha256: sha256_hex(&lock),
            },
        },
        manifest: PathBuf::from("cp-smoke-manifest.json"),
        catalog: PathBuf::from("cp-smoke-catalog.json"),
        schedule: PathBuf::from("cp-smoke-schedule.json"),
        require_build_revision: false,
    };

    let verdict = run_shake_down(&config).expect("control-plane smoke run");
    assert_eq!(
        verdict.class,
        Some(Classification::ShakeDown),
        "control-plane smoke must classify as ShakeDown: {verdict:?}"
    );
    assert!(
        verdict.findings.is_empty(),
        "control-plane smoke findings must be empty: {:?}",
        verdict.findings
    );
}
