#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The marker floor, the catalog cut and the post-cut steps of
//! `riffdbd --convert-storage` (`ADR-0384` decisions 10 (iv) to (vi), 11 to
//! 13, WP-976) over stores written by the pinned earlier binaries
//! (`scripts/build-previous-binaries`).
#[allow(dead_code)]
#[path = "../replication_follower/support.rs"]
mod support;

#[allow(dead_code)]
#[path = "previous_binaries.rs"]
mod previous_binaries;

#[allow(dead_code)]
#[path = "conversion_host_cli.rs"]
mod host_cli;

use host_cli::{LogicalContent, convert, logical_content, stderr, stdout};
use previous_binaries::{Pinned, bootstrap, commit_workload, start, start_refused};
use riffdb_storage_redb::{conversion_v1_fence_marker, conversion_v2_marker};
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use support::Fixture;

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");
const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");
const CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"catalog-v3\",\"outcome\":\"converted\"}]}";

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut value = database.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn copy_tree(from: &Path, to: &Path) {
    let metadata = fs::symlink_metadata(from).unwrap();
    if metadata.is_dir() {
        fs::create_dir_all(to).unwrap();
        fs::set_permissions(to, metadata.permissions()).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            copy_tree(&entry.path(), &to.join(entry.file_name()));
        }
    } else {
        fs::copy(from, to).unwrap();
    }
}

/// Copies every store-owned file of `from`'s `primary` store and its backup
/// root into `to`'s.
fn copy_store(from: &Fixture, to: &Fixture) {
    let source = from.database("primary");
    let target = to.database("primary");
    let name = source.file_name().unwrap().to_str().unwrap().to_owned();
    for entry in fs::read_dir(from.root()).unwrap() {
        let entry = entry.unwrap();
        let file = entry.file_name().into_string().unwrap();
        if let Some(suffix) = file.strip_prefix(&name) {
            copy_tree(&entry.path(), &sibling(&target, suffix));
        }
    }
    let backups = from.root().join("primary-backups");
    for entry in fs::read_dir(&backups).unwrap() {
        let entry = entry.unwrap();
        copy_tree(
            &entry.path(),
            &to.root().join("primary-backups").join(entry.file_name()),
        );
    }
}

/// The bytes of every store-owned file: the database and each sibling whose
/// name extends it, directories included.
fn store_bytes(database: &Path) -> u64 {
    fn tree(path: &Path) -> u64 {
        let metadata = fs::symlink_metadata(path).unwrap();
        if metadata.is_dir() {
            fs::read_dir(path)
                .unwrap()
                .map(|entry| tree(&entry.unwrap().path()))
                .sum()
        } else {
            metadata.len()
        }
    }
    let name = database.file_name().unwrap().to_str().unwrap();
    fs::read_dir(database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_str().unwrap().starts_with(name))
        .map(|entry| tree(&entry.path()))
        .sum()
}

fn marker_files(database: &Path) -> Vec<(String, Option<Vec<u8>>)> {
    [
        ".riffdb-format-v1",
        ".riffdb-format-v2",
        ".riffdb-format-original",
    ]
    .iter()
    .map(|suffix| {
        (
            (*suffix).to_owned(),
            fs::read(sibling(database, suffix)).ok(),
        )
    })
    .collect()
}

fn converted_markers() -> Vec<(String, Option<Vec<u8>>)> {
    vec![
        (
            ".riffdb-format-v1".to_owned(),
            Some(conversion_v1_fence_marker().to_vec()),
        ),
        (
            ".riffdb-format-v2".to_owned(),
            Some(conversion_v2_marker().to_vec()),
        ),
        (".riffdb-format-original".to_owned(), None),
    ]
}

/// A store `pinned` wrote and stopped: a bootstrap, a contract and
/// `allocations` commits.
async fn written_by(pinned: Pinned, allocations: usize) -> Fixture {
    written_and_stopped(pinned, allocations, false).await
}

/// As [`written_by`], stopped cleanly or killed.
async fn written_and_stopped(pinned: Pinned, allocations: usize, killed: bool) -> Fixture {
    let fixture = Fixture::new();
    let mut daemon = start(&pinned.binary(), &fixture.config("primary"));
    let mut client = fixture.client("primary").await;
    let operator = bootstrap(&mut client, fixture.root()).await;
    commit_workload(&mut client, &operator, 0, allocations).await;
    drop(client);
    if killed {
        daemon.kill();
    } else {
        daemon.stop();
    }
    fixture
}

/// The report of a production dry run into a fresh scratch directory, which
/// it leaves empty.
fn dry_run(config: &Path) -> String {
    let scratch = tempfile::tempdir().unwrap();
    let output = convert(
        Path::new(RIFFDBD),
        config,
        &[OsStr::new("--dry-run"), scratch.path().as_os_str()],
        &[],
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    stdout(&output)
}

fn field<'a>(report: &'a str, key: &str) -> &'a str {
    let rest = report
        .split(&format!("\"{key}\":"))
        .nth(1)
        .unwrap_or_else(|| panic!("{key}: {report}"));
    let end = rest.find([',', '}']).unwrap();
    rest[..end].trim_matches('"')
}

/// Tables the cut writes: the Audit row of its fact, its history row, its
/// roots in META, and the Retired registrations it removes.
const HISTORY: &str = "changelog_history/v3";
const CUT_TABLES: [&str; 2] = ["audit", HISTORY];

/// Every table but the cut's own and the history stubs hydration rewrote is
/// byte-identical; the cut adds exactly one Audit row and one history row
/// and changes no earlier one, apart from values hydration resolved.
fn assert_cut_rows(prepared: &LogicalContent, converted: &LogicalContent) {
    for (table, rows) in prepared {
        let after = converted.get(table).unwrap_or_else(|| panic!("{table}"));
        if table == "meta" {
            continue;
        }
        if CUT_TABLES.contains(&table.as_str()) {
            assert_eq!(after.len(), rows.len() + 1, "{table}");
            assert_eq!(&after[..rows.len()], &rows[..], "{table}");
        } else if table == "replication_source_holds/v1" {
            assert!(after.is_empty(), "{table}");
        } else {
            assert_eq!(after, rows, "{table}");
        }
    }
}

/// `binary` refuses the store at start-up and offers no upgrade. Every
/// build after v0.2.5 names its durable-format preflight, which runs before
/// any engine open, and changes no byte of the store. v0.2.5 logs the
/// start-up failure without its reason; its maintenance owner opens the
/// engine file read-write to prove no other process holds it before the
/// format preflight runs, which may repair the engine's allocator state and
/// rewrite its header, so for it the logical content is what stays unchanged.
fn assert_format_refused(binary: &Path, config: &Path, database: &Path, names_reason: bool) {
    let before = fs::read(database).unwrap();
    let content = (!names_reason).then(|| host_cli::repaired_logical_content(database));
    let text = start_refused(binary, config);
    assert!(
        text.contains("RDB-LOG-0004") && text.contains("\"cause\":\"startup\""),
        "{}: {text}",
        binary.display()
    );
    assert!(
        !text.to_ascii_lowercase().contains("upgrade"),
        "{}: {text}",
        binary.display()
    );
    if let Some(content) = content {
        assert!(
            host_cli::repaired_logical_content(database) == content,
            "{}",
            binary.display()
        );
    } else {
        assert!(
            text.contains("RDB-FORMAT-0101: durable-format preflight failed before database open"),
            "{}: {text}",
            binary.display()
        );
        assert_eq!(fs::read(database).unwrap(), before, "{}", binary.display());
    }
}

/// Both pinned binaries refuse the store at format preflight.
fn assert_refused_by_pinned_binaries(config: &Path, database: &Path) {
    assert_format_refused(&Pinned::V025.binary(), config, database, false);
    assert_format_refused(&Pinned::PreviousMain.binary(), config, database, true);
}

/// Every pinned binary and the release daemon refuse the converted store.
fn assert_refused_by_every_binary(config: &Path, database: &Path) {
    assert_refused_by_pinned_binaries(config, database);
    assert_format_refused(Path::new(RIFFDBD), config, database, true);
}

fn prepare_only(config: &Path) {
    let output = convert(
        Path::new(FIXTURE_HOST),
        config,
        &[],
        &[
            ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
            ("RIFFDB_TEST_CONVERSION_CUT", "validated"),
        ],
    );
    assert!(!output.status.success(), "{}", stderr(&output));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-009, CVT-010, AFC-013, AFC-014
/// The production host converts a store each pinned binary wrote: it raises
/// the markers to the final pair, commits the one cut and its post-cut
/// steps, and deletes the saved original. No earlier binary and no release
/// daemon then opens the store; every kept row is unchanged; a rerun
/// reports the same conversion and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn the_host_converts_stores_each_pinned_binary_wrote() {
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        let fixture = written_by(pinned, 20).await;
        let database = fixture.database("primary");
        let config = fixture.config("primary");
        prepare_only(&config);
        let prepared = logical_content(&database);

        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(
            stdout(&output),
            CONVERTED,
            "{pinned:?}: {}",
            stderr(&output)
        );
        assert_eq!(marker_files(&database), converted_markers(), "{pinned:?}");
        assert!(!sibling(&database, ".sagalog").exists());
        let converted = logical_content(&database);
        assert_cut_rows(&prepared, &converted);
        assert_refused_by_every_binary(&config, &database);

        let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(stdout(&rerun), CONVERTED, "{pinned:?}: {}", stderr(&rerun));
        assert_eq!(logical_content(&database), converted, "{pinned:?}");
        assert_eq!(marker_files(&database), converted_markers(), "{pinned:?}");
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-009, CVT-010, AFC-013
/// The host cut after each marker and cut edge: before the first marker
/// write the writer still serves the store; from the v1 fence on neither
/// pinned binary opens it; a rerun restores a catalog V2 store's markers
/// in reverse order and converts it, and completes a cut store, ending in
/// the same converted store as an uninterrupted run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn marker_and_cut_process_cuts_rerun_to_the_same_converted_store() {
    const CUTS: [&str; 10] = [
        "marker-saved",
        "marker-fenced",
        "marker-raised",
        "cut-preflight",
        "cut-roots",
        "cut-receipt",
        "cut-committed",
        "original-removed",
        "sagas-converted",
        "converted-validated",
    ];
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        let written = Fixture::new();
        let mut daemon = start(&pinned.binary(), &written.config("primary"));
        let mut client = written.client("primary").await;
        let operator = bootstrap(&mut client, written.root()).await;
        commit_workload(&mut client, &operator, 0, 10).await;
        let served_before = previous_binaries::served(&mut client, &operator).await;
        drop(client);
        daemon.stop();
        let reference = Fixture::new();
        copy_store(&written, &reference);
        prepare_only(&reference.config("primary"));
        let output = convert(Path::new(RIFFDBD), &reference.config("primary"), &[], &[]);
        assert_eq!(stdout(&output), CONVERTED, "{}", stderr(&output));
        let expected = logical_content(&reference.database("primary"));
        for cut in CUTS {
            let fixture = Fixture::new();
            copy_store(&written, &fixture);
            let database = fixture.database("primary");
            let config = fixture.config("primary");
            let original = marker_files(&database);
            let output = convert(
                Path::new(FIXTURE_HOST),
                &config,
                &[],
                &[
                    ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                    ("RIFFDB_TEST_CONVERSION_CUT", cut),
                ],
            );
            assert!(
                !output.status.success() && stdout(&output).is_empty(),
                "{pinned:?} {cut}: {}",
                stderr(&output)
            );
            let served = cut == "marker-saved";
            if served {
                // Only the saved copy exists beside the unchanged markers,
                // and the writer starts and serves the store.
                assert_eq!(&marker_files(&database)[..2], &original[..2]);
                let mut daemon = start(&pinned.binary(), &config);
                let mut client = fixture.client("primary").await;
                assert_eq!(
                    previous_binaries::served(&mut client, &operator).await,
                    served_before,
                    "{pinned:?}"
                );
                drop(client);
                daemon.stop();
            } else {
                assert_refused_by_pinned_binaries(&config, &database);
            }
            let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
            assert_eq!(
                stdout(&output),
                CONVERTED,
                "{pinned:?} {cut}: {}",
                stderr(&output)
            );
            assert_eq!(
                marker_files(&database),
                converted_markers(),
                "{pinned:?} {cut}"
            );
            // The writer's own start appended its clean close, which the
            // conversion then keeps; every other cut converts to the same rows.
            if !served {
                assert_eq!(logical_content(&database), expected, "{pinned:?} {cut}");
            }
        }

        // A rerun after a crash on a raised catalog V2 store restores the
        // saved markers in reverse order: cut at each restore edge, the store
        // is still refused by both pinned binaries until the original v1 or v2
        // marker is back, and the next rerun converts it.
        for restore in ["marker-restored-v2", "marker-restored-v1"] {
            let fixture = Fixture::new();
            copy_store(&written, &fixture);
            let database = fixture.database("primary");
            let config = fixture.config("primary");
            let original = marker_files(&database);
            for cut in ["marker-raised", restore] {
                let output = convert(
                    Path::new(FIXTURE_HOST),
                    &config,
                    &[],
                    &[
                        ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                        ("RIFFDB_TEST_CONVERSION_CUT", cut),
                    ],
                );
                assert!(!output.status.success(), "{pinned:?} {cut}");
            }
            let found = marker_files(&database);
            let fence = Some(conversion_v1_fence_marker().to_vec());
            assert_eq!(found[2].1, original[0].1.clone().or(original[1].1.clone()));
            match (pinned, restore) {
                // v0.2.5's original is its v1 marker: the v2 marker goes
                // first, then the v1 marker is rewritten.
                (Pinned::V025, "marker-restored-v2") => {
                    assert_eq!((&found[0].1, &found[1].1), (&fence, &None));
                    assert_refused_by_pinned_binaries(&config, &database);
                }
                // A main build's original is its v2 marker: it is rewritten
                // first, then the v1 fence goes.
                (Pinned::PreviousMain, "marker-restored-v2") => {
                    assert_eq!((&found[0].1, &found[1].1), (&fence, &original[1].1));
                    assert_refused_by_pinned_binaries(&config, &database);
                }
                // Both original markers are back; the saved file still is.
                (_, _) => assert_eq!(&found[..2], &original[..2]),
            }
            let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
            assert_eq!(
                stdout(&output),
                CONVERTED,
                "{pinned:?} {restore}: {}",
                stderr(&output)
            );
            assert_eq!(logical_content(&database), expected, "{pinned:?} {restore}");
        }
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-008
/// A dry run on a cleanly stopped and on a crashed v0.2.5 Standard store
/// runs the whole conversion on a copy: its outcome, predicted cut receipt,
/// retirement record and counts equal the real run's, the original's
/// markers and logical content are unchanged, and the copy is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn the_dry_run_predicts_the_real_runs_records() {
    for killed in [false, true] {
        let fixture = written_and_stopped(Pinned::V025, 20, killed).await;
        let database = fixture.database("primary");
        let config = fixture.config("primary");
        let markers = marker_files(&database);
        let before = host_cli::repaired_logical_content(&database);
        let predicted = dry_run(&config);
        assert_eq!(marker_files(&database), markers, "killed={killed}");
        assert_eq!(
            host_cli::repaired_logical_content(&database),
            before,
            "killed={killed}"
        );
        assert_eq!(field(&predicted, "outcome"), "converted", "{predicted}");
        assert_eq!(field(&predicted, "catalog"), "v2", "{predicted}");
        assert_eq!(field(&predicted, "retirement"), "null", "{predicted}");
        assert_eq!(field(&predicted, "saga_rows"), "0", "{predicted}");
        assert!(field(&predicted, "final_bytes").parse::<u64>().unwrap() > 0);

        let prepared = host_cli::repaired_logical_content(&database);
        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(stdout(&output), CONVERTED, "{}", stderr(&output));
        let converted = logical_content(&database);
        // The predicted counts and final size are the real run's: the
        // registrations its cut removed, the saga rows it rewrote, and the
        // bytes of every store-owned file it left.
        let holds = |content: &LogicalContent| {
            content
                .get("replication_source_holds/v1")
                .map_or(0, Vec::len)
        };
        let removed = holds(&prepared) - holds(&converted);
        assert_eq!(
            field(&predicted, "retired_registrations"),
            removed.to_string()
        );
        assert_eq!(
            field(&predicted, "saga_rows"),
            rewritten_sagas(&prepared, &converted).to_string()
        );
        assert_eq!(
            field(&predicted, "final_bytes"),
            store_bytes(&database).to_string(),
            "killed={killed}"
        );
        let cut = field(&predicted, "cut_receipt");
        assert!(
            converted[HISTORY].iter().any(|(_, value)| {
                value.iter().map(|b| format!("{b:02x}")).collect::<String>() == cut
            }),
            "killed={killed}: the predicted cut receipt is the real one"
        );
        // A dry run of the converted store reads the real records back.
        let after = dry_run(&config);
        for key in ["outcome", "cut_receipt", "retirement"] {
            assert_eq!(field(&after, key), field(&predicted, key), "{key}");
        }
        assert_eq!(logical_content(&database), converted);
    }
}

/// How many saga rows of `converted` are not byte-identical to `prepared`'s:
/// the rows the conversion wrote.
fn rewritten_sagas(prepared: &LogicalContent, converted: &LogicalContent) -> usize {
    let table =
        riffdb_storage_api::AuthoritativeNamespaceV1::ApplicationInstallationCampaigns.table();
    let before: std::collections::BTreeMap<_, _> =
        prepared.get(table).into_iter().flatten().cloned().collect();
    let rows: std::collections::BTreeMap<_, _> = converted
        .get(table)
        .into_iter()
        .flatten()
        .cloned()
        .collect();
    saga_rows(converted)
        .keys()
        .filter(|key| before.get(*key) != rows.get(*key))
        .count()
}

/// The saga rows of `content`, decoded, by key: every campaign-table row
/// whose canonical state is a saga instance encoding.
fn saga_rows(
    content: &LogicalContent,
) -> std::collections::BTreeMap<Vec<u8>, riffdb_types::StoredSagaInstanceV2> {
    use riffdb_types::{SAGA_INSTANCE_MAGIC, SAGA_INSTANCE_MAGIC_V2, StoredSagaInstanceV2};
    let table =
        riffdb_storage_api::AuthoritativeNamespaceV1::ApplicationInstallationCampaigns.table();
    content
        .get(table)
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| {
            let campaign = riffdb_storage_api::decode_application_installation_campaign_v1(value)
                .unwrap()
                .into_parts()
                .0;
            let state = campaign.canonical_state();
            (state.starts_with(SAGA_INSTANCE_MAGIC) || state.starts_with(SAGA_INSTANCE_MAGIC_V2))
                .then(|| {
                    (
                        key.clone(),
                        StoredSagaInstanceV2::decode_canonical_bytes(state).unwrap(),
                    )
                })
        })
        .collect()
}

/// A store the previous main build wrote by running `sagas` checkout sagas
/// through its public API to completion, then stopped cleanly.
async fn written_with_sagas(sagas: u64) -> Fixture {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationValue, AttemptBudget, ClientSagaStatus,
    };
    use std::collections::BTreeMap;
    let one = || AttemptBudget::new(1).unwrap();
    let fixture = Fixture::new();
    let mut daemon = start(&Pinned::PreviousMain.binary(), &fixture.config("primary"));
    let mut client = fixture.client("primary").await;
    let operator = previous_binaries::bootstrap_contract(
        &mut client,
        fixture.root(),
        include_str!("../grpc/fixtures/checkout_saga.riff"),
    )
    .await;
    let mut application = fixture.application_client().await;
    for (command, key, value) in [
        ("SeedInventory", "sku", "available"),
        ("SeedWallet", "user_id", "balance"),
    ] {
        let input = BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String(command.to_owned()),
            ),
            (key.to_owned(), ApplicationValue::U64(1)),
            (value.to_owned(), ApplicationValue::U64(100)),
        ]);
        let request = ApplicationCommand::new(command.to_owned(), Some(1), input).unwrap();
        application
            .execute_command(request, one(), &operator.metadata)
            .await
            .unwrap();
    }
    for ordinal in 1..=sagas {
        let saga_id = riffdb_types::SagaId::from_unix_milliseconds_and_random(
            100,
            [(ordinal % 251) as u8; 10],
        )
        .unwrap()
        .to_string();
        let input = BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String(format!("conversion-{ordinal}")),
            ),
            ("order_id".to_owned(), ApplicationValue::U64(ordinal)),
            ("sku".to_owned(), ApplicationValue::U64(1)),
            ("user_id".to_owned(), ApplicationValue::U64(1)),
            ("quantity".to_owned(), ApplicationValue::U64(1)),
            ("amount".to_owned(), ApplicationValue::U64(1)),
            ("reject_order".to_owned(), ApplicationValue::Bool(false)),
        ]);
        let result = application
            .start_saga(
                "CheckoutOrder",
                Some(&saga_id),
                input,
                Some(std::time::Duration::from_secs(5)),
                one(),
                &operator.metadata,
            )
            .await
            .unwrap();
        assert_eq!(result.instance.status, ClientSagaStatus::Completed);
    }
    drop(application);
    drop(client);
    daemon.stop();
    fixture
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: SGC-012, CVT-009
/// Sagas the previous main build ran through its public API, held in its
/// journal when it stopped, are carried by the conversion: step (ii) folds
/// them into rows in the V1 layout, the dry run counts them, and after the
/// cut every one is in the V2 layout with the same identity, status and
/// ledger, each committed effectful step pinned to the capability that ran it
/// or listed as underivable, and no `.sagalog` remains. A rerun converts no
/// row twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn sagas_the_previous_build_ran_are_carried_into_the_v2_layout() {
    use riffdb_types::{SagaRowFormatV1, StepAuthorityPinV1};
    const SAGAS: u64 = 3;
    let fixture = written_with_sagas(SAGAS).await;
    let database = fixture.database("primary");
    let config = fixture.config("primary");
    prepare_only(&config);
    let prepared = saga_rows(&logical_content(&database));
    assert_eq!(prepared.len(), SAGAS as usize, "step (ii) folds every saga");
    assert!(
        prepared
            .values()
            .all(|saga| saga.row_format() == SagaRowFormatV1::V1),
        "a catalog V2 build writes the V1 layout"
    );
    let predicted = dry_run(&config);
    assert_eq!(
        field(&predicted, "saga_rows"),
        SAGAS.to_string(),
        "{predicted}"
    );

    let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
    assert_eq!(stdout(&output), CONVERTED, "{}", stderr(&output));
    assert!(!sibling(&database, ".sagalog").exists());
    let content = logical_content(&database);
    let converted = saga_rows(&content);
    assert_eq!(
        converted.keys().collect::<Vec<_>>(),
        prepared.keys().collect::<Vec<_>>()
    );
    for (key, saga) in &converted {
        let before = &prepared[key];
        assert_eq!(saga.row_format(), SagaRowFormatV1::V2);
        assert_eq!(saga.saga_id(), before.saga_id());
        assert_eq!(saga.terminal_outcome(), before.terminal_outcome());
        assert_eq!(saga.step_ledger().len(), before.step_ledger().len());
        assert!(!saga.step_ledger().is_empty());
        for entry in saga.step_ledger() {
            // Each committed step is pinned by capability identity to the
            // operator that ran it, whose capability the store keeps.
            assert!(
                matches!(
                    entry.authority_pin(),
                    Some(StepAuthorityPinV1::Pinned { .. })
                ),
                "{entry:?}"
            );
        }
    }
    assert_refused_by_every_binary(&config, &database);

    let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
    assert_eq!(stdout(&rerun), CONVERTED, "{}", stderr(&rerun));
    assert_eq!(logical_content(&database), content);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: SGC-012, CVT-010
/// The saga rows convert in bounded batches, each its own commit, folding a
/// legacy `.sagalog`: a later log revision replaces its row and a saga only
/// the log holds is written as a new row. Cut before the first batch
/// commits, between batch commits, after the last and before the legacy
/// `.sagalog` is deleted, the store is already
/// cut, so both pinned binaries refuse it at format preflight; after a cut
/// between batches the first batch alone is in the V2 layout; and one rerun
/// completes it to the same converted store as an uninterrupted run, with no
/// `.sagalog` left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn saga_batch_process_cuts_rerun_to_the_same_converted_store() {
    use riffdb_types::SagaRowFormatV1;
    // Above one batch of 64 rows: two batch commits.
    const SAGAS: u64 = 70;
    const BATCH: usize = 64;
    let written = written_with_sagas(SAGAS).await;
    prepare_only(&written.config("primary"));
    let prepared = logical_content(&written.database("primary"));
    // No pinned binary leaves a `.sagalog`, which only earlier main builds
    // wrote. One is laid beside the prepared store in that layout: a frame
    // per saga holding the row it already folded; for the first saga a later
    // frame at the next revision (one more retry), which the conversion must
    // take over the row; and a frame for a saga no row holds, which the
    // conversion must write as a new row.
    let table =
        riffdb_storage_api::AuthoritativeNamespaceV1::ApplicationInstallationCampaigns.table();
    let rows: std::collections::BTreeMap<_, _> =
        prepared.get(table).into_iter().flatten().cloned().collect();
    let mut log = Vec::new();
    let mut frame = |payload: &[u8]| {
        log.extend_from_slice(b"RDBSAGA1");
        log.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        log.extend_from_slice(
            riffdb_types::hash(riffdb_types::HashDomain::CanonicalValue, payload).as_bytes(),
        );
        log.extend_from_slice(payload);
    };
    let folded = saga_rows(&prepared);
    for key in folded.keys() {
        frame(&rows[key]);
    }
    let (first_key, first) = folded.iter().next().unwrap();
    let mut newer = first.to_parts();
    newer.revision = riffdb_types::SagaRevision::new(first.revision().get() + 1).unwrap();
    newer.retry_count += 1;
    let newer = riffdb_types::StoredSagaInstanceV2::from_parts(newer).unwrap();
    frame(
        &riffdb_storage_redb::saga_conversion::encode_saga_row_for_conversion(&newer)
            .unwrap()
            .1,
    );
    let mut only = first.to_parts();
    only.saga_id =
        riffdb_types::SagaId::from_unix_milliseconds_and_random(100, [0xee; 10]).unwrap();
    only.caller_idempotency_key = riffdb_types::IdempotencyKey::new("log-only-saga").unwrap();
    let only = riffdb_types::StoredSagaInstanceV2::from_parts(only).unwrap();
    let only_key = only.saga_id().as_bytes().to_vec();
    assert!(!rows.contains_key(&only_key));
    frame(
        &riffdb_storage_redb::saga_conversion::encode_saga_row_for_conversion(&only)
            .unwrap()
            .1,
    );
    fs::write(sibling(&written.database("primary"), ".sagalog"), log).unwrap();
    let reference = Fixture::new();
    copy_store(&written, &reference);
    let output = convert(Path::new(RIFFDBD), &reference.config("primary"), &[], &[]);
    assert_eq!(stdout(&output), CONVERTED, "{}", stderr(&output));
    let expected = logical_content(&reference.database("primary"));
    // Every folded row plus the log-only saga, each in the V2 layout; the
    // first carries the log's later revision.
    assert_eq!(rewritten_sagas(&prepared, &expected), SAGAS as usize + 1);
    let converted = saga_rows(&expected);
    assert_eq!(converted[first_key].revision(), newer.revision());
    assert_eq!(converted[first_key].retry_count(), newer.retry_count());
    assert_eq!(converted[&only_key].saga_id(), only.saga_id());
    assert!(
        converted
            .values()
            .all(|saga| saga.row_format() == SagaRowFormatV1::V2)
    );

    for cut in [
        "sagas-staged",
        "sagas-committed",
        "sagas-staged#2",
        "sagas-committed#2",
        "sagas-staged#3",
        "sagas-committed#3",
        "sagas-folded",
    ] {
        let fixture = Fixture::new();
        copy_store(&written, &fixture);
        let database = fixture.database("primary");
        let config = fixture.config("primary");
        let output = convert(
            Path::new(FIXTURE_HOST),
            &config,
            &[],
            &[
                ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                ("RIFFDB_TEST_CONVERSION_CUT", cut),
            ],
        );
        assert!(
            !output.status.success() && stdout(&output).is_empty(),
            "{cut}: {}",
            stderr(&output)
        );
        let v2 = |database: &Path| {
            saga_rows(&host_cli::repaired_logical_content(database))
                .values()
                .filter(|saga| saga.row_format() == SagaRowFormatV1::V2)
                .count()
        };
        // The two table batches, then the log-only saga's own batch.
        let converted = match cut {
            "sagas-staged" => 0,
            "sagas-committed" | "sagas-staged#2" => BATCH,
            "sagas-committed#2" | "sagas-staged#3" => SAGAS as usize,
            _ => SAGAS as usize + 1,
        };
        assert_eq!(v2(&database), converted, "{cut}");
        if cut == "sagas-folded" {
            assert!(sibling(&database, ".sagalog").exists(), "{cut}");
        }
        assert_refused_by_pinned_binaries(&config, &database);

        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(stdout(&output), CONVERTED, "{cut}: {}", stderr(&output));
        assert!(!sibling(&database, ".sagalog").exists(), "{cut}");
        assert_eq!(logical_content(&database), expected, "{cut}");
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-010
/// A rerun on a raised catalog V2 store restores the saved markers in two
/// file steps. When the second fails (the data directory is made read-only
/// while the host is paused between them), the store is left with the v1
/// fence or a raised v2 marker, so the host reports it partly converted, not
/// unchanged; both pinned binaries still refuse it, and once the directory is
/// writable again one rerun completes the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_restore_failing_between_its_steps_is_reported_partly_converted() {
    use std::os::unix::fs::PermissionsExt as _;
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        let fixture = written_by(pinned, 3).await;
        let database = fixture.database("primary");
        let config = fixture.config("primary");
        let production = ("RIFFDB_TEST_CONVERSION_REGISTRY", "production");
        let output = convert(
            Path::new(FIXTURE_HOST),
            &config,
            &[],
            &[production, ("RIFFDB_TEST_CONVERSION_CUT", "marker-raised")],
        );
        assert!(!output.status.success(), "{pinned:?}");
        let directory = database.parent().unwrap().to_path_buf();
        let writable = fs::metadata(&directory).unwrap().permissions();
        let output = host_cli::convert_paused(
            Path::new(FIXTURE_HOST),
            &config,
            &[],
            &[production],
            "marker-restored-v2",
            || {
                fs::set_permissions(&directory, fs::Permissions::from_mode(0o500)).unwrap();
            },
        );
        fs::set_permissions(&directory, writable).unwrap();
        let text = stderr(&output);
        assert!(
            !output.status.success() && stdout(&output).is_empty(),
            "{pinned:?}: {text}"
        );
        assert!(
            text.contains("phase=marker_restore conversion=catalog-v3")
                && text.contains("the store is partly converted: run the same command again")
                && !text.contains("no marker was changed"),
            "{pinned:?}: {text}"
        );
        assert_refused_by_pinned_binaries(&config, &database);
        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(
            stdout(&output),
            CONVERTED,
            "{pinned:?}: {}",
            stderr(&output)
        );
        assert_eq!(marker_files(&database), converted_markers(), "{pinned:?}");
    }
}
