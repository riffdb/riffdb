#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The stopped-node storage conversion host, `riffdbd --convert-storage
//! <ALIAS> [start args]` (`ADR-0379` decision 12, `ADR-0384` decisions 7, 10
//! and 13), driven as real processes over a real store and its `server.toml`.
//!
//! The production binary registers the catalog conversion's intake,
//! preparation and predecessor validation, and no marker or commit. The
//! `riffdbd-storage-conversion-fixture` binary runs the same host with the
//! test-fixtures registry: a marker step that writes a fixture
//! `.riffdb-format-v1` fence beside the current `.riffdb-format-v2` (an
//! inventory the ordinary preflight refuses as ambiguous, like `ADR-0384`
//! decision 13's intermediate inventories), then two conversions, `fixture-a`
//! and `fixture-b`, each with a plan and a three-step ledger in sibling files.
//! The binary can be cut by `abort` at the n-th occurrence of a named phase
//! edge, or paused at one.
#[allow(dead_code)]
#[path = "../replication_follower/support.rs"]
mod support;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use support::{Fixture, seed_primary, stop};

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");
const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");
/// Bounds one host process; a debug-build run takes a few seconds.
const HOST_DEADLINE: Duration = Duration::from_secs(120);
const OUTPUT_LIMIT: u64 = 64 * 1024;
const FENCE: &str = ".riffdb-format-v1";
const A_PLAN: &str = ".riffdb-conversion-fixture-a-plan";
const A_LEDGER: &str = ".riffdb-conversion-fixture-a-ledger";
const B_PLAN: &str = ".riffdb-conversion-fixture-b-plan";
const B_LEDGER: &str = ".riffdb-conversion-fixture-b-ledger";
const FIXTURE_FILES: [&str; 5] = [FENCE, A_PLAN, A_LEDGER, B_PLAN, B_LEDGER];
const NOTHING_TO_CONVERT: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[]}";
const CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"fixture-a\",\"outcome\":\"converted\"},{\"name\":\"fixture-b\",\"outcome\":\"converted\"}]}";
const ALREADY_CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"already_raised\",\"conversions\":[{\"name\":\"fixture-a\",\"outcome\":\"already_converted\"},{\"name\":\"fixture-b\",\"outcome\":\"already_converted\"}]}";
const UNCHANGED: &str = "the store was not changed";
const RESTORED: &str = "the original marker was restored";
const PARTLY: &str = "an earlier run already partly converted the store";
const LEFT_RAISED: &str = "whether a conversion had committed is not known";
/// The fence bytes of the first step of the fixture's two-step raise.
const PARTIAL_FENCE: &[u8] = b"riffdb-conversion-fixture-fence/v1\nstate=fenced\n";
/// Every phase edge of the host and of both fixture conversions, in run
/// order, with the occurrence of a repeated edge after `#`.
const CUTS: [&str; 17] = [
    "owner-held",
    "assessed",
    "fixture-plan-staged",
    "prepared",
    "fixture-plan-staged#2",
    "prepared#2",
    "fixture-marker-staged",
    "fixture-marker-fenced",
    "fixture-marker-staged#2",
    "marked",
    "fixture-ledger-staged",
    "fixture-step-committed",
    "fixture-step-committed#2",
    "committed",
    "fixture-ledger-staged#4",
    "fixture-step-committed#4",
    "committed#2",
];

/// Reads at most `OUTPUT_LIMIT` bytes of one child stream on its own thread.
fn drain(stream: impl std::io::Read + Send + 'static) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stream.take(OUTPUT_LIMIT).read_to_end(&mut bytes);
        bytes
    })
}

/// Waits for `child` on its own thread, killing it and failing the test when
/// it outlives `HOST_DEADLINE`. No sleep and no unbounded wait.
fn wait_bounded(child: Child) -> ExitStatus {
    let pid = child.id();
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        let mut child = child;
        let _ = sender.send(child.wait());
    });
    match receiver.recv_timeout(HOST_DEADLINE) {
        Ok(status) => status.expect("wait for the conversion host"),
        Err(_) => {
            let _ = Command::new("kill")
                .arg("-KILL")
                .arg(pid.to_string())
                .status();
            panic!("the conversion host outlived its deadline");
        }
    }
}

fn command(binary: &str, alias: &str, start: &[OsString], environment: &[(&str, &str)]) -> Command {
    let mut command = Command::new(binary);
    command
        .env_clear()
        .arg("--convert-storage")
        .arg(alias)
        .args(start)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in environment {
        command.env(name, value);
    }
    command
}

/// One bounded host process: `binary --convert-storage ALIAS <start args>`,
/// with an empty environment apart from `environment`.
fn host(binary: &str, alias: &str, start: &[OsString], environment: &[(&str, &str)]) -> Output {
    let mut child = command(binary, alias, start, environment)
        .stdin(Stdio::null())
        .spawn()
        .expect("spawn the conversion host");
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    let status = wait_bounded(child);
    Output {
        status,
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    }
}

fn config_args(config: &Path) -> Vec<OsString> {
    vec!["--config".into(), config.as_os_str().to_owned()]
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("utf-8 report")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("utf-8 diagnostics")
}

#[track_caller]
fn assert_converted(output: &Output, report: &str) {
    assert!(output.status.success(), "host failed: {}", stderr(output));
    assert_eq!(stdout(output).trim_end(), report);
}

#[track_caller]
fn assert_refused(output: &Output, step: &str, reason: &str, store: &str) -> String {
    assert_eq!(output.status.code(), Some(1), "{}", stderr(output));
    assert!(output.stdout.is_empty());
    let diagnostics = stderr(output);
    assert!(
        diagnostics.contains(&format!("step={step} reason={reason}"))
            && diagnostics.contains(store),
        "{diagnostics}"
    );
    diagnostics
}

#[track_caller]
fn assert_cut(output: &Output, cut: &str) {
    assert!(
        output.status.code().is_none() && output.stdout.is_empty(),
        "{cut}: the run must end at its cut: {}",
        stderr(output)
    );
}

/// Every directory and file under `root` with its bytes, the store's
/// database, markers, journal and backup root included.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if fs::symlink_metadata(&path).unwrap().is_dir() {
                pending.push(path);
                entries.insert(relative, None);
            } else {
                entries.insert(relative, Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut value = database.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

/// Removes the fixture conversions' files and any staging file they left.
fn remove_fixture_files(database: &Path) {
    for suffix in FIXTURE_FILES {
        for path in [
            sibling(database, suffix),
            sibling(database, &format!("{suffix}.staging")),
        ] {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("remove a fixture file: {error}"),
            }
        }
    }
}

fn ledger_steps(database: &Path, ledger: &str) -> usize {
    fs::read_to_string(sibling(database, ledger)).map_or(0, |text| {
        text.lines()
            .filter(|line| line.starts_with("step="))
            .count()
    })
}

fn exists(database: &Path, suffix: &str) -> bool {
    sibling(database, suffix).exists()
}

/// The exact plan bytes the fixture writes for `conversion`.
fn plan_bytes(database: &Path, conversion: &str) -> Vec<u8> {
    format!(
        "riffdb-conversion-fixture-plan/v1\nconversion={conversion}\nsteps=3\ndatabase_bytes={}\n",
        fs::metadata(database).unwrap().len()
    )
    .into_bytes()
}

fn protected(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

/// A stopped primary with its bootstrap capability, created and seeded by
/// the production daemon and the legitimate bootstrap transition.
fn stopped_seeded_primary() -> Fixture {
    let fixture = Fixture::new();
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    seed_primary(&fixture.database("primary"));
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    fixture
}

/// A daemon start that must be refused before readiness.
#[track_caller]
fn assert_daemon_start_refused(fixture: &Fixture) {
    let mut process = fixture.spawn("primary", None);
    let exit = process.wait_for_exit(HOST_DEADLINE).unwrap();
    assert!(!exit.status.success(), "the daemon must refuse this store");
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008, STO-012
/// The host refuses a live store, an unknown alias, a corrupt format marker
/// and validation inputs that do not cover the store, each before any
/// change, and the production binary, which registers no conversion, changes
/// nothing on a current store.
#[test]
fn conversion_host_refuses_a_live_or_foreign_store_without_changing_a_byte() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));

    // A running daemon holds the exclusive maintenance owner for its life.
    let mut live = fixture.start("primary", None);
    for binary in [RIFFDBD, FIXTURE_HOST] {
        let output = host(binary, "default", &config, &[]);
        assert_refused(&output, "exclusive_owner", "store_in_use", UNCHANGED);
    }
    for suffix in FIXTURE_FILES {
        assert!(!exists(&database, suffix));
    }
    stop(&mut live);

    // A second server.toml whose capability key file holds another key id:
    // the inputs are built from it exactly as a start would build them.
    let wrong_keys = root.join("other-capability.keys");
    protected(
        &wrong_keys,
        b"riffdb-capability-digest-keys-v1\n2:404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f\n",
    );
    let document = fs::read_to_string(fixture.config("primary")).unwrap();
    let capability_line = format!("capability_keys = {:?}", root.join("capability.keys"));
    assert!(document.contains(&capability_line));
    let wrong_config = root.join("other-keys.toml");
    fs::write(
        &wrong_config,
        document.replace(
            &capability_line,
            &format!("capability_keys = {wrong_keys:?}"),
        ),
    )
    .unwrap();

    let original = snapshot(&root);

    for binary in [RIFFDBD, FIXTURE_HOST] {
        assert_refused(
            &host(binary, "other", &config, &[]),
            "configuration",
            "unknown_database_alias",
            UNCHANGED,
        );
        assert_refused(
            &host(binary, "Default", &config, &[]),
            "arguments",
            "invalid_database_alias",
            UNCHANGED,
        );
        assert_eq!(snapshot(&root), original);
    }

    // The fixture conversion validates the store completely with the inputs
    // the configuration names; another key inventory is refused unchanged.
    assert_refused(
        &host(FIXTURE_HOST, "default", &config_args(&wrong_config), &[]),
        "fixture-a",
        "validation",
        UNCHANGED,
    );
    assert_eq!(snapshot(&root), original);

    // A ledger without a plan or a raised marker is foreign.
    fs::write(
        sibling(&database, A_LEDGER),
        b"riffdb-conversion-fixture-ledger/v1\nstep=1\n",
    )
    .unwrap();
    let planted = snapshot(&root);
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-a",
        "foreign_inventory",
        UNCHANGED,
    );
    assert_eq!(snapshot(&root), planted);
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);

    // A durable-format marker the binary cannot decode is refused before the
    // engine opens, by both registries, naming the typed identities.
    let marker = sibling(&database, ".riffdb-format-v2");
    let marker_bytes = fs::read(&marker).unwrap();
    let mut corrupt = marker_bytes.clone();
    corrupt[0] ^= 0xff;
    fs::write(&marker, &corrupt).unwrap();
    let planted = snapshot(&root);
    let production = assert_refused(
        &host(RIFFDBD, "default", &config, &[]),
        "format",
        "foreign_format",
        UNCHANGED,
    );
    assert!(
        production.contains("current=unknown binary=alpha-"),
        "{production}"
    );
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "marker",
        "foreign_format",
        UNCHANGED,
    );
    assert_eq!(snapshot(&root), planted);
    fs::write(&marker, &marker_bytes).unwrap();
    assert_eq!(snapshot(&root), original);

    // The production registry runs the whole catalog conversion (ADR-0384
    // decisions 7 to 13, WP-969 and WP-976): a catalog V2 store is converted
    // under the final marker pair; a catalog V3 store has nothing to
    // convert. The configuration is resolved as a start resolves it, from
    // the environment when no flag names it.
    let expected = NOTHING_TO_CONVERT;
    assert_converted(&host(RIFFDBD, "default", &config, &[]), expected);
    let config_path = fixture.config("primary");
    let output = host(
        RIFFDBD,
        "default",
        &[],
        &[("RIFFDB_CONFIG", config_path.to_str().unwrap())],
    );
    assert_converted(&output, expected);
    assert_eq!(fs::read(&marker).unwrap(), marker_bytes);
    // The store still starts as it did.
    let mut process = fixture.start("primary", None);
    stop(&mut process);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008, REC-001, REC-004, STO-012
/// A process cut at every phase edge of both fixture conversions is
/// completed by rerunning the same command, to exactly the state of an uncut
/// run: the marker appears only after both conversions prepared and before
/// the first commit, conversions commit in registry order, no commit step is
/// repeated or skipped, and the store's database, `.riffdb-format-v2` marker
/// and journal are byte-identical throughout, so no allocator, metadata
/// category, command, event or audit advances. While the marker is raised the
/// previous binary refuses the store; without the conversion files it starts.
#[test]
fn fixture_conversion_is_idempotent_across_a_process_cut_in_each_phase() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    let original = snapshot(&root);

    // The uncut run, then a rerun that finds everything done.
    assert_converted(&host(FIXTURE_HOST, "default", &config, &[]), CONVERTED);
    let converted = snapshot(&root);
    assert_converted(
        &host(FIXTURE_HOST, "default", &config, &[]),
        ALREADY_CONVERTED,
    );
    assert_eq!(snapshot(&root), converted);
    // The conversion added exactly its five files and changed no other byte.
    let mut stripped = converted.clone();
    for suffix in FIXTURE_FILES {
        let name = sibling(database.strip_prefix(&root).unwrap(), suffix);
        assert!(stripped.remove(&name).is_some(), "{suffix} written");
    }
    assert_eq!(stripped, original);
    // The raised marker makes the store unreadable by the previous writer.
    assert_daemon_start_refused(&fixture);
    assert_eq!(snapshot(&root), converted);

    for cut in CUTS {
        remove_fixture_files(&database);
        assert_eq!(snapshot(&root), original);
        let cut_run = host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", cut)],
        );
        assert_cut(&cut_run, cut);
        let fence = exists(&database, FENCE);
        let plans = (exists(&database, A_PLAN), exists(&database, B_PLAN));
        let steps = (
            ledger_steps(&database, A_LEDGER),
            ledger_steps(&database, B_LEDGER),
        );
        // The marker never precedes both plans; no step precedes the marker;
        // fixture-b commits only after fixture-a is complete.
        assert!(!fence || plans == (true, true), "{cut}");
        assert!(steps == (0, 0) || fence, "{cut}");
        assert!(steps.1 == 0 || steps.0 == 3, "{cut}");
        let expected = match cut {
            "owner-held" | "assessed" => {
                assert_eq!(snapshot(&root), original, "{cut}: nothing changed");
                (false, (false, false), (0, 0))
            }
            "fixture-plan-staged" => (false, (false, false), (0, 0)),
            "prepared" | "fixture-plan-staged#2" => (false, (true, false), (0, 0)),
            "prepared#2" | "fixture-marker-staged" => (false, (true, true), (0, 0)),
            "fixture-marker-fenced"
            | "fixture-marker-staged#2"
            | "marked"
            | "fixture-ledger-staged" => (true, (true, true), (0, 0)),
            "fixture-step-committed" => (true, (true, true), (1, 0)),
            "fixture-step-committed#2" => (true, (true, true), (2, 0)),
            "committed" | "fixture-ledger-staged#4" => (true, (true, true), (3, 0)),
            "fixture-step-committed#4" => (true, (true, true), (3, 1)),
            "committed#2" => (true, (true, true), (3, 3)),
            _ => unreachable!(),
        };
        assert_eq!((fence, plans, steps), expected, "{cut}");
        let rerun = host(FIXTURE_HOST, "default", &config, &[]);
        assert!(rerun.status.success(), "{cut}: {}", stderr(&rerun));
        assert_eq!(snapshot(&root), converted, "{cut}: rerun completes exactly");
    }

    // The store opens and stops as it did before any conversion ran.
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);
    let mut process = fixture.start("primary", None);
    stop(&mut process);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// `ADR-0384` decision 10: a rerun while no conversion has committed repeats
/// the preparation even though an earlier run raised the marker, and a
/// refusal or failure before the first commit restores the original marker.
#[test]
fn a_rerun_before_any_commit_prepares_again_and_a_refusal_restores_the_marker() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    let original = snapshot(&root);
    let cut = |edge: &str| {
        host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", edge)],
        )
    };

    // Raised, nothing committed: the rerun reaches preparation again.
    assert_cut(&cut("marked"), "marked");
    assert!(exists(&database, FENCE));
    assert_cut(&cut("prepared"), "rerun prepared");
    assert_converted(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"already_raised\",\"conversions\":[{\"name\":\"fixture-a\",\"outcome\":\"converted\"},{\"name\":\"fixture-b\",\"outcome\":\"converted\"}]}",
    );

    // A cut just after the restore leaves the original marker durable.
    remove_fixture_files(&database);
    assert_cut(&cut("marked"), "marked");
    fs::write(
        sibling(&database, B_PLAN),
        b"riffdb-conversion-fixture-plan/v1\n",
    )
    .unwrap();
    assert_cut(&cut("restored"), "restored");
    assert!(!exists(&database, FENCE), "the restore was durable");
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-b",
        "fixture_plan_mismatch",
        UNCHANGED,
    );

    // Raised, nothing committed, then a refusal: the marker is restored and
    // a daemon opens the store again.
    remove_fixture_files(&database);
    assert_cut(&cut("marked"), "marked");
    fs::write(
        sibling(&database, B_PLAN),
        b"riffdb-conversion-fixture-plan/v1\n",
    )
    .unwrap();
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-b",
        "fixture_plan_mismatch",
        RESTORED,
    );
    assert!(!exists(&database, FENCE), "the original marker is restored");
    assert_eq!(
        (
            ledger_steps(&database, A_LEDGER),
            ledger_steps(&database, B_LEDGER)
        ),
        (0, 0)
    );
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);
    let mut process = fixture.start("primary", None);
    stop(&mut process);

    // A raise cut between its staging write and its rename leaves the
    // original marker; the rerun completes.
    assert_cut(&cut("fixture-marker-staged"), "marker staged");
    assert!(!exists(&database, FENCE));
    assert!(host(FIXTURE_HOST, "default", &config, &[]).status.success());
    assert_eq!(
        (
            ledger_steps(&database, A_LEDGER),
            ledger_steps(&database, B_LEDGER)
        ),
        (3, 3)
    );
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// After a commit has landed no refusal restores the marker, and the
/// refusal says the store is already partly converted.
#[test]
fn a_refusal_after_a_commit_reports_a_partly_converted_store() {
    let fixture = stopped_seeded_primary();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "fixture-step-committed")],
        ),
        "first step",
    );
    let plan = fs::read(sibling(&database, B_PLAN)).unwrap();
    fs::write(
        sibling(&database, B_PLAN),
        b"riffdb-conversion-fixture-plan/v1\n",
    )
    .unwrap();
    let before = snapshot(fixture.root());
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-b",
        "fixture_plan_mismatch",
        PARTLY,
    );
    assert_eq!(
        snapshot(fixture.root()),
        before,
        "nothing restored or changed"
    );
    fs::write(sibling(&database, B_PLAN), plan).unwrap();
    assert!(host(FIXTURE_HOST, "default", &config, &[]).status.success());
    assert_eq!(
        (
            ledger_steps(&database, A_LEDGER),
            ledger_steps(&database, B_LEDGER)
        ),
        (3, 3)
    );
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// Conversions finish in registry order: a later conversion complete while
/// an earlier one is pending was not written by this binary.
#[test]
fn progress_out_of_registry_order_is_refused() {
    let fixture = stopped_seeded_primary();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "marked")],
        ),
        "marked",
    );
    fs::write(
        sibling(&database, B_PLAN),
        plan_bytes(&database, "fixture-b"),
    )
    .unwrap();
    fs::write(
        sibling(&database, B_LEDGER),
        b"riffdb-conversion-fixture-ledger/v1\nstep=1\nstep=2\nstep=3\n",
    )
    .unwrap();
    let before = snapshot(fixture.root());
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "marker",
        "foreign_inventory",
        PARTLY,
    );
    assert_eq!(snapshot(fixture.root()), before);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// Conversions act under the host's held exclusive owner: the fixture reads
/// the promotion receipt ledger through it, and a ledger it cannot read is a
/// refusal before any change.
#[test]
fn conversions_read_the_receipt_ledger_through_the_held_owner() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let config = config_args(&fixture.config("primary"));
    let ledger = root
        .join("primary-backups")
        .join(".maintenance")
        .join("replication_promotion");
    if !ledger.exists() {
        fs::DirBuilder::new().mode(0o700).create(&ledger).unwrap();
    }
    fs::write(ledger.join("not-a-receipt"), b"x").unwrap();
    let planted = snapshot(&root);
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-a",
        "receipt_ledger",
        UNCHANGED,
    );
    assert_eq!(snapshot(&root), planted);
    fs::remove_file(ledger.join("not-a-receipt")).unwrap();
    assert_converted(&host(FIXTURE_HOST, "default", &config, &[]), CONVERTED);
}

// req: PRT-008
/// An absent store is refused by a read-only probe before custody, so the
/// owner creates nothing in a backup root that does not yet exist.
#[test]
fn an_absent_store_is_refused_without_creating_a_backup_tree() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let document = fs::read_to_string(fixture.config("primary")).unwrap();
    let database_line = format!("database = {:?}", fixture.database("primary"));
    let backups_line = format!("backup_root = {:?}", root.join("primary-backups"));
    assert!(document.contains(&database_line) && document.contains(&backups_line));
    let absent = root.join("absent.toml");
    fs::write(
        &absent,
        document
            .replace(
                &database_line,
                &format!("database = {:?}", root.join("absent.redb")),
            )
            .replace(
                &backups_line,
                &format!("backup_root = {:?}", root.join("absent-backups")),
            ),
    )
    .unwrap();
    let before = snapshot(&root);
    for binary in [RIFFDBD, FIXTURE_HOST] {
        assert_refused(
            &host(binary, "default", &config_args(&absent), &[]),
            "format",
            "no_store",
            UNCHANGED,
        );
        assert_eq!(snapshot(&root), before);
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// A daemon started while the host holds the exclusive owner is refused,
/// and the held run then completes; the host is paused deterministically at
/// the edge where it holds the owner.
#[test]
fn a_daemon_start_is_refused_while_the_host_holds_the_owner() {
    let fixture = stopped_seeded_primary();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    let mut child = command(
        FIXTURE_HOST,
        "default",
        &config,
        &[("RIFFDB_TEST_CONVERSION_PAUSE", "owner-held")],
    )
    .stdin(Stdio::piped())
    .spawn()
    .expect("spawn the conversion host");
    let stdout = drain(child.stdout.take().unwrap());
    let (lines, paused) = mpsc::channel();
    let stderr = BufReader::new(child.stderr.take().unwrap());
    let stderr = thread::spawn(move || {
        let mut retained = String::new();
        for line in stderr.lines().take(64) {
            let line = line.unwrap_or_default();
            let _ = lines.send(line.clone());
            retained.push_str(&line);
            retained.push('\n');
        }
        retained
    });
    let line = paused
        .recv_timeout(HOST_DEADLINE)
        .expect("the host pauses holding the owner");
    assert_eq!(line, "riffdb-conversion-paused-v1\towner-held");

    let held = snapshot(fixture.root());
    assert_daemon_start_refused(&fixture);
    assert_eq!(
        snapshot(fixture.root()),
        held,
        "the refused start changed nothing"
    );
    assert!(!exists(&database, FENCE));

    child.stdin.take().unwrap().write_all(b"resume\n").unwrap();
    let status = wait_bounded(child);
    let diagnostics = stderr.join().unwrap();
    assert!(status.success(), "{diagnostics}");
    assert_eq!(
        String::from_utf8(stdout.join().unwrap())
            .unwrap()
            .trim_end(),
        CONVERTED
    );
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// `ADR-0384` decision 10 (iv): a commit fault before any conversion commit
/// has landed restores the original marker, so the previous binary opens the
/// store; the rerun then completes.
#[test]
fn a_commit_fault_before_anything_lands_restores_the_marker() {
    let fixture = stopped_seeded_primary();
    let root = fixture.root().to_path_buf();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    let original = snapshot(&root);
    let failed = host(
        FIXTURE_HOST,
        "default",
        &config,
        &[("RIFFDB_TEST_CONVERSION_FAIL", "first-ledger")],
    );
    assert_eq!(failed.status.code(), Some(1), "{}", stderr(&failed));
    let diagnostics = stderr(&failed);
    assert!(
        diagnostics.contains("phase=commit conversion=fixture-a class=fixture_injected")
            && diagnostics.contains(RESTORED),
        "{diagnostics}"
    );
    assert!(!exists(&database, FENCE), "the original marker is restored");
    assert_eq!(ledger_steps(&database, A_LEDGER), 0);
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    assert_converted(&host(FIXTURE_HOST, "default", &config, &[]), CONVERTED);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// A refusal restores the marker exactly when no commit of any conversion
/// has landed, read from every conversion's progress, and leaves it raised
/// only when a progress cannot be read.
#[test]
fn a_refusal_restores_only_when_no_conversion_can_have_committed() {
    let fixture = stopped_seeded_primary();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    let mismatch = b"riffdb-conversion-fixture-plan/v1\n";

    // fixture-a refused while fixture-b has committed a step.
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "fixture-step-committed#4")],
        ),
        "fixture-b first step",
    );
    let plan = fs::read(sibling(&database, A_PLAN)).unwrap();
    fs::write(sibling(&database, A_PLAN), mismatch).unwrap();
    let before = snapshot(fixture.root());
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-a",
        "fixture_plan_mismatch",
        PARTLY,
    );
    assert_eq!(snapshot(fixture.root()), before, "the marker stays raised");
    fs::write(sibling(&database, A_PLAN), plan).unwrap();
    assert!(host(FIXTURE_HOST, "default", &config, &[]).status.success());

    // fixture-a, the first conversion, refused under a raised marker with
    // nothing landed: the original marker is restored.
    remove_fixture_files(&database);
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "marked")],
        ),
        "marked",
    );
    fs::write(sibling(&database, A_PLAN), mismatch).unwrap();
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-a",
        "fixture_plan_mismatch",
        RESTORED,
    );
    assert!(!exists(&database, FENCE), "the original marker is restored");
    let mut process = fixture.start("primary", None);
    stop(&mut process);

    // A progress that cannot be read leaves the marker raised.
    remove_fixture_files(&database);
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "marked")],
        ),
        "marked",
    );
    fs::create_dir(sibling(&database, A_LEDGER)).unwrap();
    let before = snapshot(fixture.root());
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture-a",
        "foreign_inventory",
        LEFT_RAISED,
    );
    assert_eq!(snapshot(fixture.root()), before);
    assert!(exists(&database, FENCE));
    fs::remove_dir(sibling(&database, A_LEDGER)).unwrap();
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: PRT-008
/// A marker left partly raised by a cut two-step raise is completed by the
/// rerun while nothing has committed, and refused when a commit is present.
#[test]
fn a_partly_raised_marker_is_raised_again_or_refused_under_commits() {
    let fixture = stopped_seeded_primary();
    let database = fixture.database("primary");
    let config = config_args(&fixture.config("primary"));
    assert_cut(
        &host(
            FIXTURE_HOST,
            "default",
            &config,
            &[("RIFFDB_TEST_CONVERSION_CUT", "fixture-marker-fenced")],
        ),
        "fenced",
    );
    assert_eq!(fs::read(sibling(&database, FENCE)).unwrap(), PARTIAL_FENCE);
    // A commit beside a partly raised marker was not written by this binary.
    fs::write(
        sibling(&database, A_LEDGER),
        b"riffdb-conversion-fixture-ledger/v1\nstep=1\n",
    )
    .unwrap();
    let before = snapshot(fixture.root());
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "marker",
        "foreign_inventory",
        PARTLY,
    );
    assert_eq!(snapshot(fixture.root()), before);
    // Without it the rerun prepares again and completes the raise.
    fs::remove_file(sibling(&database, A_LEDGER)).unwrap();
    assert_converted(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"already_raised\",\"conversions\":[{\"name\":\"fixture-a\",\"outcome\":\"converted\"},{\"name\":\"fixture-b\",\"outcome\":\"converted\"}]}",
    );
}
