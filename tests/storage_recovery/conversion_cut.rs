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

/// Every pinned binary and the release daemon refuse the converted store.
fn assert_refused_by_every_binary(config: &Path) {
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        assert!(!start_refused(&pinned.binary(), config).is_empty());
    }
    assert!(!start_refused(Path::new(RIFFDBD), config).is_empty());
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

// req: CVT-009, CVT-010, AFC-013, AFC-014
/// The production host converts a store each pinned binary wrote: it raises
/// the markers to the final pair, commits the one cut and its post-cut
/// steps, and deletes the saved original. No earlier binary and no release
/// daemon then opens the store; every kept row is unchanged; a rerun
/// reports the same conversion and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
        assert_refused_by_every_binary(&config);

        let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(stdout(&rerun), CONVERTED, "{pinned:?}: {}", stderr(&rerun));
        assert_eq!(logical_content(&database), converted, "{pinned:?}");
        assert_eq!(marker_files(&database), converted_markers(), "{pinned:?}");
    }
}

// req: CVT-009, CVT-010, AFC-013
/// The host cut after each marker and cut edge: before the first marker
/// write the writer still serves the store; from the v1 fence on neither
/// pinned binary opens it; a rerun restores a catalog V2 store's markers
/// in reverse order and converts it, and completes a cut store, ending in
/// the same converted store as an uninterrupted run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
        let written = written_by(pinned, 10).await;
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
            if cut == "marker-saved" {
                // Only the saved copy exists beside the unchanged markers.
                assert_eq!(&marker_files(&database)[..2], &original[..2]);
            } else {
                for other in [Pinned::V025, Pinned::PreviousMain] {
                    assert!(!start_refused(&other.binary(), &config).is_empty());
                }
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
            assert_eq!(logical_content(&database), expected, "{pinned:?} {cut}");
        }
    }
}

// req: CVT-008
/// A dry run on a cleanly stopped and on a crashed v0.2.5 Standard store
/// runs the whole conversion on a copy: its outcome, predicted cut receipt,
/// retirement record and counts equal the real run's, the original's
/// markers and logical content are unchanged, and the copy is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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

        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(stdout(&output), CONVERTED, "{}", stderr(&output));
        let converted = logical_content(&database);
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

// req: SGC-012, CVT-009
/// Sagas the previous main build ran through its public API, held in its
/// journal when it stopped, are carried by the conversion: step (ii) folds
/// them into rows in the V1 layout, the dry run counts them, and after the
/// cut every one is in the V2 layout with the same identity, status and
/// ledger, each committed effectful step pinned to the capability that ran it
/// or listed as underivable, and no `.sagalog` remains. A rerun converts no
/// row twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sagas_the_previous_build_ran_are_carried_into_the_v2_layout() {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationValue, AttemptBudget, ClientSagaStatus,
    };
    use riffdb_types::{SagaRowFormatV1, StepAuthorityPinV1};
    use std::collections::BTreeMap;
    const SAGAS: u64 = 3;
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
    for ordinal in 1..=SAGAS {
        let saga_id =
            riffdb_types::SagaId::from_unix_milliseconds_and_random(100, [ordinal as u8; 10])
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
    assert_refused_by_every_binary(&config);

    let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
    assert_eq!(stdout(&rerun), CONVERTED, "{}", stderr(&rerun));
    assert_eq!(logical_content(&database), content);
}
