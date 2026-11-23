#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The stopped-node storage conversion host, `riffdbd --convert-storage
//! <ALIAS> [start args]` (`ADR-0379` decision 12, `ADR-0384` decision 7),
//! driven as real processes over a real store and its `server.toml`.
//!
//! The production binary registers no conversion. The
//! `riffdbd-storage-conversion-fixture` binary runs the same host with the
//! test-fixtures registry (one marker step, one conversion whose durable state
//! is three sibling files of the database) and can be cut by `abort` at any
//! named phase edge.
#[allow(dead_code)]
#[path = "../replication_follower/support.rs"]
mod support;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use support::{Fixture, seed_primary, stop};

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");
const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");
const FIXTURE_FILES: [&str; 3] = [
    ".riffdb-conversion-fixture-plan",
    ".riffdb-conversion-fixture-marker",
    ".riffdb-conversion-fixture-ledger",
];
const NOTHING_TO_CONVERT: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[]}";
const CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"fixture\",\"outcome\":\"converted\"}]}";
const ALREADY_CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"already_raised\",\"conversions\":[{\"name\":\"fixture\",\"outcome\":\"already_converted\"}]}";
/// Every phase edge of the host and of the fixture conversion, in run order.
const CUTS: [&str; 9] = [
    "assessed",
    "fixture-plan-staged",
    "prepared",
    "fixture-marker-staged",
    "marked",
    "fixture-ledger-staged",
    "fixture-step-committed",
    "committed",
    // The fixture commits several bounded steps; a cut after the first and
    // a rerun must not repeat or skip one.
    "fixture-step-committed",
];

/// One host process: `binary --convert-storage ALIAS <start args>`, with an
/// empty environment apart from `environment`.
fn host(binary: &str, alias: &str, start: &[OsString], environment: &[(&str, &str)]) -> Output {
    let mut command = Command::new(binary);
    command
        .env_clear()
        .arg("--convert-storage")
        .arg(alias)
        .args(start);
    for (name, value) in environment {
        command.env(name, value);
    }
    command.output().expect("spawn the conversion host")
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
fn assert_refused(output: &Output, step: &str, reason: &str) {
    assert_eq!(output.status.code(), Some(1), "{}", stderr(output));
    assert!(output.stdout.is_empty());
    let diagnostics = stderr(output);
    assert!(
        diagnostics.contains(&format!("step={step} reason={reason}:"))
            && diagnostics.contains("the store was not changed"),
        "{diagnostics}"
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

/// Removes the fixture conversion's files and any staging file it left.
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

// req: PRT-008, STO-012
/// The host refuses a live store, an unknown alias, a foreign format or
/// fixture inventory and validation inputs that do not cover the store, each
/// before any change, and the production binary, which registers no
/// conversion, changes nothing on a current store.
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
        assert_refused(&output, "exclusive_owner", "store_in_use");
    }
    for suffix in FIXTURE_FILES {
        assert!(!sibling(&database, suffix).exists());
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

    // The production registry is empty: a current store has nothing to
    // convert, and no byte, marker or row changes.
    let output = host(RIFFDBD, "default", &config, &[]);
    assert_converted(&output, NOTHING_TO_CONVERT);
    assert_eq!(snapshot(&root), original);
    // The configuration is resolved as a start resolves it: from the
    // environment when no flag names it.
    let config_path = fixture.config("primary");
    let output = host(
        RIFFDBD,
        "default",
        &[],
        &[("RIFFDB_CONFIG", config_path.to_str().unwrap())],
    );
    assert_converted(&output, NOTHING_TO_CONVERT);
    assert_eq!(snapshot(&root), original);

    for binary in [RIFFDBD, FIXTURE_HOST] {
        assert_refused(
            &host(binary, "other", &config, &[]),
            "configuration",
            "unknown_database_alias",
        );
        assert_refused(
            &host(binary, "Default", &config, &[]),
            "arguments",
            "invalid_database_alias",
        );
        assert_eq!(snapshot(&root), original);
    }

    // The fixture conversion validates the store completely with the inputs
    // the configuration names; another key inventory is refused unchanged.
    assert_refused(
        &host(FIXTURE_HOST, "default", &config_args(&wrong_config), &[]),
        "fixture",
        "validation",
    );
    assert_eq!(snapshot(&root), original);

    // A fixture marker this binary never writes is a foreign inventory.
    fs::write(
        sibling(&database, ".riffdb-conversion-fixture-marker"),
        b"foreign",
    )
    .unwrap();
    let planted = snapshot(&root);
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "marker",
        "foreign_inventory",
    );
    assert_eq!(snapshot(&root), planted);
    remove_fixture_files(&database);

    // A ledger without a marker is foreign to the conversion as well.
    fs::write(
        sibling(&database, ".riffdb-conversion-fixture-ledger"),
        b"riffdb-conversion-fixture-ledger/v1\n",
    )
    .unwrap();
    let planted = snapshot(&root);
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture",
        "foreign_inventory",
    );
    assert_eq!(snapshot(&root), planted);
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);

    // A durable-format marker the binary cannot decode is refused before the
    // engine opens, by both registries.
    let marker = sibling(&database, ".riffdb-format-v2");
    let marker_bytes = fs::read(&marker).unwrap();
    let mut corrupt = marker_bytes.clone();
    corrupt[0] ^= 0xff;
    fs::write(&marker, &corrupt).unwrap();
    let planted = snapshot(&root);
    for binary in [RIFFDBD, FIXTURE_HOST] {
        assert_refused(
            &host(binary, "default", &config, &[]),
            "format",
            "foreign_format",
        );
        assert_eq!(snapshot(&root), planted);
    }
    fs::write(&marker, &marker_bytes).unwrap();
    assert_eq!(snapshot(&root), original);

    // The store still starts as it did.
    let mut process = fixture.start("primary", None);
    stop(&mut process);
}

// req: PRT-008, REC-001, REC-004, STO-012
/// A process cut at every phase edge of the fixture conversion is completed
/// by rerunning the same command, to exactly the state of an uncut run: the
/// marker appears only after preparation and before the first commit, no
/// commit step is repeated or skipped, and the store's database, format
/// markers and journal are byte-identical throughout, so no allocator,
/// metadata category, command, event or audit advances and the store starts
/// as before.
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
    // The conversion added exactly its three files and changed no other byte.
    let mut stripped = converted.clone();
    for suffix in FIXTURE_FILES {
        let name = sibling(Path::new(database.file_name().unwrap()), suffix);
        assert!(stripped.remove(&name).is_some(), "{suffix} written");
    }
    assert_eq!(stripped, original);

    for (index, cut) in CUTS.iter().enumerate() {
        remove_fixture_files(&database);
        assert_eq!(snapshot(&root), original);
        let environment = [("RIFFDB_TEST_CONVERSION_CUT", *cut)];
        if index == CUTS.len() - 1 {
            // Cut after the first step; the cut run below resumes at the
            // second step and is cut after it.
            let first = host(FIXTURE_HOST, "default", &config, &environment);
            assert!(!first.status.success());
            assert_eq!(
                fs::read(sibling(&database, ".riffdb-conversion-fixture-ledger")).unwrap(),
                b"riffdb-conversion-fixture-ledger/v1\nstep=1\n"
            );
        }
        let cut_run = host(FIXTURE_HOST, "default", &config, &environment);
        assert!(
            cut_run.status.code().is_none() && cut_run.stdout.is_empty(),
            "{cut}: the run must end at its cut"
        );
        let marker = sibling(&database, ".riffdb-conversion-fixture-marker").exists();
        let plan = sibling(&database, ".riffdb-conversion-fixture-plan").exists();
        let ledger = sibling(&database, ".riffdb-conversion-fixture-ledger").exists();
        match *cut {
            "assessed" => assert_eq!(snapshot(&root), original, "assessment changes nothing"),
            "fixture-plan-staged" => assert!(!plan && !marker && !ledger),
            "prepared" | "fixture-marker-staged" => assert!(plan && !marker && !ledger),
            "marked" | "fixture-ledger-staged" => assert!(plan && marker && !ledger),
            _ => assert!(plan && marker && ledger),
        }
        if index == CUTS.len() - 1 {
            assert_eq!(
                fs::read(sibling(&database, ".riffdb-conversion-fixture-ledger")).unwrap(),
                b"riffdb-conversion-fixture-ledger/v1\nstep=1\nstep=2\n",
                "the resumed run neither repeats nor skips a step"
            );
        }
        let rerun = host(FIXTURE_HOST, "default", &config, &[]);
        assert!(rerun.status.success(), "{cut}: {}", stderr(&rerun));
        assert_eq!(snapshot(&root), converted, "{cut}: rerun completes exactly");
    }

    // A changed store after preparation is refused, before any change.
    remove_fixture_files(&database);
    fs::write(
        sibling(&database, ".riffdb-conversion-fixture-plan"),
        b"riffdb-conversion-fixture-plan/v1\nsteps=3\ndatabase_bytes=1\n",
    )
    .unwrap();
    let planted = snapshot(&root);
    assert_refused(
        &host(FIXTURE_HOST, "default", &config, &[]),
        "fixture",
        "fixture_plan_mismatch",
    );
    assert_eq!(snapshot(&root), planted);
    remove_fixture_files(&database);
    assert_eq!(snapshot(&root), original);

    // The store opens and stops as it did before any conversion ran.
    let mut process = fixture.start("primary", None);
    stop(&mut process);
}
