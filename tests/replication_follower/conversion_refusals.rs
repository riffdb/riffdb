//! Conversion intake refusals of `riffdbd --convert-storage` (`ADR-0384`
//! decision 8, WP-969) over replication states only a running cluster
//! reaches. Stores are written by the pinned previous main build (epoch 2,
//! writer 2, catalog V2, `scripts/build-previous-binaries`), so every leg
//! converts the same predecessor: v0.2.5 cannot attach a follower to, fence,
//! or promote a store under this harness.
// req: CVT-006
use super::conversion_host_cli::{
    assert_prepared, assert_refused, assert_same_bytes, convert, snapshot, stderr, stdout,
};
use super::previous_binaries::{Pinned, bootstrap_administrator};
use super::{support::*, workload};
use riffdb_client_rust::{CallMetadata, v1};
use riffdb_storage_api::ChangelogLineageV3;
use riffdb_testkit_server::process::ChildProcessController;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");

fn previous_main() -> PathBuf {
    Pinned::PreviousMain.binary()
}

/// Starts the pinned previous main build as `name`.
fn start_previous(fixture: &Fixture, name: &str, mode: Option<&str>) -> ChildProcessController {
    fixture.start_binary(&previous_main(), name, mode)
}

/// The lineage of the cleanly stopped store at `database`.
fn lineage_of(database: &Path) -> ChangelogLineageV3 {
    use redb::{ReadableDatabase as _, TableDefinition};
    let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
        .metadata_key()
        .unwrap();
    let engine = redb::Builder::new().open_read_only(database).unwrap();
    let read = engine.begin_read().unwrap();
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    let row = meta.get(key).unwrap().unwrap();
    riffdb_storage_api::decode_changelog_history_state_v3(row.value())
        .unwrap()
        .value()
        .lineage()
}

/// A primary the pinned previous main build initialized and serves, with
/// its first capability bootstrapped over the public API.
async fn previous_primary(
    fixture: &Fixture,
) -> (ChildProcessController, ChangelogLineageV3, CallMetadata) {
    let mut primary = start_previous(fixture, "primary", None);
    stop(&mut primary);
    let lineage = lineage_of(&fixture.database("primary"));
    let primary = start_previous(fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    let admin = bootstrap_administrator(&mut client, fixture.root())
        .await
        .metadata;
    (primary, lineage, admin)
}

/// One host run over `config`. A follower's configuration names its source,
/// which the daemon's own resolver admits only with `--mode follower`; the
/// host takes the same start arguments as the daemon.
pub(super) fn host(config: &Path, arguments: &[&OsStr]) -> std::process::Output {
    let mut all = arguments.to_vec();
    if config.ends_with("follower.toml") {
        all.extend([OsStr::new("--mode"), OsStr::new("follower")]);
    }
    convert(Path::new(RIFFDBD), config, &all, &[])
}

pub(super) fn dry_run(config: &Path, extra: &[&OsStr]) -> String {
    let scratch = tempfile::tempdir().unwrap();
    let mut arguments = vec![OsStr::new("--dry-run"), scratch.path().as_os_str()];
    arguments.extend_from_slice(extra);
    let output = host(config, &arguments);
    assert!(output.status.success(), "{}", stderr(&output));
    stdout(&output)
}

// req: REP-002, REP-003
/// An unregistered follower attached over the replication stream and applied
/// its frames. The host refuses the follower's store as an attached follower,
/// naming bootstrap from the converted primary, and the primary's, which keeps
/// the stream's legacy source hold, as holding one legacy hold, naming
/// `riffdb follower retire`; every byte of both stores is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attached_follower_and_its_primarys_legacy_hold_are_refused() {
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &replication);
    workload::deploy(&mut client, &admin).await;
    let mut follower = start_previous(&fixture, "follower", Some("follower"));
    // The follower applies the first workload commit live, then stops.
    workload::run_observed(&fixture, &mut client, &admin, async |count, commit| {
        if count == 1 {
            super::wait_for_commit(&fixture, &admin, commit).await;
            stop(&mut follower);
        }
    })
    .await;
    drop(client);
    stop(&mut primary);

    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("follower"), &[]),
        "intake",
        "attached_follower",
    );
    assert!(text.contains("bootstrap"), "{text}");
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "legacy_holds",
    );
    assert!(
        text.contains(" holds=1:") && text.contains("riffdb follower retire"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));
}

// req: REP-003
/// A follower registration that never attached is live and refused with its
/// count and the `riffdb follower retire` remedy, every byte unchanged; after
/// `RetireFollower` the retired registration no longer refuses, and the dry
/// run counts it among the registrations the cut removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_registration_is_refused_and_a_retired_one_is_not() {
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let mut client = fixture.client("primary").await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![0x71; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(201),
                target: Some(target.clone()),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registration receipt");
    };
    drop(client);
    stop(&mut primary);
    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "live_registrations",
    );
    assert!(
        text.contains(" registrations=1:") && text.contains("riffdb follower retire"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    primary = start_previous(&fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    let retired = client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: request_id(202),
                target: Some(target),
                registration_generation: registered.registration_generation,
            },
            &admin,
        )
        .await
        .unwrap();
    assert!(matches!(
        retired.result,
        Some(v1::retire_follower_response::Result::Receipt(_))
    ));
    drop(client);
    stop(&mut primary);
    let report = dry_run(&fixture.config("primary"), &[]);
    assert!(report.contains("\"retired_registrations\":1,"), "{report}");
    assert_prepared(&host(&fixture.config("primary"), &[]));
}

// req: CVT-006, PRJ-004
/// The document board projection (`columnar_reads`' contract) is built while
/// configured, then left behind the tail while the daemon runs without it:
/// the host refuses the store with its lagging derived-provider checkpoints'
/// count, naming the
/// old binary's start or the projection's removal, and changes no byte. Once
/// the writer has run with the projection again it catches up, and the store
/// is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lagging_derived_provider_is_refused_until_it_catches_up() {
    use super::columnar_reads::{authority, deploy, nearest, scalar, write};
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let config = fixture.config("primary");
    let mut client = fixture.client("primary").await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    write(
        &mut client,
        &caller,
        70,
        0x11,
        "first",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);
    let plain = fs::read_to_string(&config).unwrap();
    fixture.configure_document_projection("primary");
    let projected = fs::read_to_string(&config).unwrap();
    primary = start_previous(&fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    write(
        &mut client,
        &caller,
        71,
        0x11,
        "second",
        [0.0, 1.0, 0.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);

    fs::write(&config, &plain).unwrap();
    primary = start_previous(&fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    let head = write(
        &mut client,
        &caller,
        72,
        0x11,
        "third",
        [0.0, 0.0, 1.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);
    fs::write(&config, &projected).unwrap();
    let original = snapshot(fixture.root());
    // The board's two columnar providers each hold a checkpoint behind the
    // tail.
    let reason = "derived_provider_behind";
    let text = assert_refused(&host(&config, &[]), "intake", reason);
    assert!(
        text.contains(" providers=2:") && text.contains("or remove that provider"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    // The writer catches both providers up: each query waits causally for
    // the last commit, and a candidate generation the start began may still
    // be building when the daemon stops, so the remedy is repeated.
    let token = riffdb_types::CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        riffdb_types::CommitSequence::new(head).unwrap(),
    );
    for _ in 0..8 {
        primary = start_previous(&fixture, "primary", None);
        let mut queries = fixture.application_client().await;
        scalar(&mut queries, &caller, token.clone()).await;
        nearest(&mut queries, &caller, module, head).await;
        drop(queries);
        stop(&mut primary);
        let scratch = tempfile::tempdir().unwrap();
        let output = host(
            &config,
            &[OsStr::new("--dry-run"), scratch.path().as_os_str()],
        );
        if output.status.success() {
            assert_prepared(&host(&config, &[]));
            return;
        }
        assert_refused(&output, "intake", reason);
    }
    panic!("the derived providers never caught up under their writer");
}
