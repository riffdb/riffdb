//! A refused operator cutover leaves the store exactly as it found it. Every
//! precondition of a promotion or demotion cutover is decided before the store
//! is opened for writing, so a refusal on a cleanly closed store writes no byte
//! of the `.redb` file, its format marker or any sibling. A crashed store has
//! only its engine allocator state repaired, exactly as any engine open would.
// req: AFC-003
use super::{
    oracle, primary_fence,
    promoted_restart::{CutoverPending, cutover_pending_follower},
    proxy,
    refused_start::{assert_refused, assert_unchanged, snapshot, stopped_populated_primary},
    support::*,
    workload,
};
use riffdb_client_rust::{BearerCredential, CallMetadata, v1};
use riffdb_storage_api::*;
use riffdb_storage_redb::RedbMaintenanceStorage;
use riffdb_types::*;
use serde::Serialize;
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;

// An operator retrying a promotion cutover that already committed is refused:
// the store is no longer an attached follower. The retry must not rewrite the
// promoted store it inspects. The stores come from real daemons; the cutover is
// the storage owner the daemon drives, called through its public interface
// because the daemon itself proves every precondition before calling it.
// req: AFC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retried_promotion_cutover_is_refused_without_rewriting_the_promoted_store() {
    let fixture = Fixture::new();
    let CutoverPending {
        mut owner, record, ..
    } = cutover_pending_follower(&fixture).await;
    owner.apply_promotion_cutover(&record).unwrap();
    let before = snapshot(fixture.root());
    assert!(
        owner.apply_promotion_cutover(&record).is_err(),
        "a committed cutover cannot be applied twice"
    );
    assert_unchanged(&before, &snapshot(fixture.root()));
    drop(owner);
}

// A daemon finding an interrupted demotion at start-up completes it before
// opening any route. When the recorded promotion anchor receipt is not a
// canonical lossless switchover receipt, the demotion is refused and the
// daemon does not start. That refusal must leave the former primary's store,
// its journal and every sibling byte-identical.
// req: AFC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_demotion_at_startup_leaves_the_primary_store_byte_identical() {
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    forge_interrupted_demotion(
        &fixture,
        lineage,
        &replication,
        &ForgedDemotion {
            fence_operation_id: "018f0000-0000-7000-8000-0000000000f1".to_owned(),
            registration_generation: 1,
            expected_handoff_sequence: 1,
            // Valid hex, not an encoded promotion receipt.
            receipt_hex: "00".to_owned(),
            role_published: false,
        },
    );
    let before = snapshot(fixture.root());
    assert_refused(&fixture, "primary", None);
    assert_unchanged(&before, &snapshot(fixture.root()));
}

// The same start-up demotion with a canonical lossless switchover receipt for
// this store, refused by the store's state: the recorded handoff lies beyond
// the store's history tail. The receipt passes every check made from its bytes,
// so the refusal is decided on the inspected store, a cleanly stopped Standard
// primary with its journal beside it. It must leave every byte unchanged.
// req: AFC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_refused_by_store_state_at_startup_leaves_the_primary_store_byte_identical() {
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Stop), End::Stop).await;
    assert!(
        fixture
            .data_directory("primary")
            .join("primary.redb.riffjournal")
            .exists(),
        "a Standard primary keeps its journal beside the store"
    );
    let anchor = lossless_anchor(&fixture, &fenced);
    forge_interrupted_demotion(
        &fixture,
        fenced.lineage,
        &fenced.replication,
        &ForgedDemotion {
            fence_operation_id: uuid(fenced.request.fence_operation_id().as_bytes()),
            registration_generation: fenced.request.generation().get(),
            expected_handoff_sequence: anchor.handoff.sequence().get() + 1_000,
            receipt_hex: hex(&anchor.receipt),
            role_published: false,
        },
    );
    let before = snapshot(fixture.root());
    assert_refused(&fixture, "primary", None);
    assert_unchanged(&before, &snapshot(fixture.root()));
}

// An attached follower that never applied the source fence cannot advance to
// the switchover anchor: the handoff lies beyond its tail. The canonical
// receipt passes every byte check, so the refusal is decided on the inspected
// follower store, which must be left byte-identical.
// req: AFC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn anchor_advance_refused_by_follower_state_leaves_the_store_byte_identical() {
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Stop), End::Stop).await;
    let anchor = lossless_anchor(&fixture, &fenced);
    let mut owner = follower_owner(&fixture);
    let before = snapshot(fixture.root());
    assert!(
        owner
            .advance_attached_follower_to_switchover_anchor(anchor.published, &anchor.receipt)
            .is_err(),
        "a follower behind the handoff cannot take the anchor"
    );
    assert_unchanged(&before, &snapshot(fixture.root()));
    drop(owner);
}

// A `Fork` crossing takes only a canonical `Fork` anchor receipt whose
// inheritance fact names this follower's lineage and tail (ADR-0410 decision
// 2). Bytes that are no receipt, and a canonical receipt that is a lossless
// switchover anchor rather than a `Fork` anchor, are refused from the
// inspected follower store, which is left byte-identical.
// req: AFC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_crossing_refused_without_a_fork_anchor_leaves_the_store_byte_identical() {
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Stop), End::Stop).await;
    let anchor = lossless_anchor(&fixture, &fenced);
    let mut owner = follower_owner(&fixture);
    let before = snapshot(fixture.root());
    assert!(
        owner
            .advance_attached_follower_across_fork_anchor(&[0])
            .is_err(),
        "bytes that are no receipt cross nothing"
    );
    assert!(
        owner
            .advance_attached_follower_across_fork_anchor(&anchor.receipt)
            .is_err(),
        "a switchover anchor is not a Fork anchor"
    );
    assert_unchanged(&before, &snapshot(fixture.root()));
    drop(owner);
}

// The same refused advance on a follower killed mid-stream. The store needs
// engine repair before any engine can read it, and the refusal may perform
// that repair and nothing else: the result is exactly the crashed bytes after
// a bare engine open, so committed rows, the marker and every sibling are
// unchanged.
// req: AFC-003, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashed_follower_anchor_advance_refusal_only_repairs_the_engine() {
    use std::os::unix::fs::MetadataExt as _;
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Kill), End::Stop).await;
    let anchor = lossless_anchor(&fixture, &fenced);
    let store = fixture.database("follower");
    assert!(
        matches!(
            redb::ReadOnlyDatabase::open(&store),
            Err(redb::DatabaseError::RepairAborted)
        ),
        "a killed follower must leave its store needing engine repair"
    );
    let mut owner = follower_owner(&fixture);
    let oracle = tempfile::tempdir().unwrap();
    let repaired = oracle.path().join("repaired.redb");
    fs::copy(&store, &repaired).unwrap();
    drop(redb::Database::open(&repaired).unwrap());
    let repaired = fs::read(&repaired).unwrap();
    let inode = fs::metadata(&store).unwrap().ino();
    let mut expected = snapshot(fixture.root());
    for (path, bytes) in &mut expected {
        // The store and any hard link to it (a receiver candidate) share bytes.
        if bytes.is_some() && fs::metadata(fixture.root().join(path)).unwrap().ino() == inode {
            *bytes = Some(repaired.clone());
        }
    }
    assert!(
        owner
            .advance_attached_follower_to_switchover_anchor(anchor.published, &anchor.receipt)
            .is_err()
    );
    assert_unchanged(&expected, &snapshot(fixture.root()));
    drop(owner);
}

// A Standard primary killed after the source fence holds receipts committed
// after the fence in its journal only: its engine tables end at the fence. The
// lossless handoff is the source's journal tail, past the engine's. Demoting
// the store replays that suffix before deciding; without the replay the
// handoff would lie beyond the inspected tail and the demotion would be
// refused. Every commit survives on the attached follower it becomes.
// req: AFC-003, REC-001, REP-011
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_of_a_killed_standard_primary_replays_its_journal_suffix() {
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Stop), End::Kill).await;
    demote_primary(&fixture, &fenced, true);
}

// A cleanly stopped primary's journal sits at the engine's frontier, so its
// demotion decides without any replay and still keeps every commit.
// req: AFC-003, REP-011
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_of_a_cleanly_stopped_primary_skips_the_journal_replay() {
    let fixture = Fixture::new();
    let fenced = fenced_primary(&fixture, Some(End::Stop), End::Stop).await;
    demote_primary(&fixture, &fenced, false);
}

#[cfg(feature = "test-fixtures")]
fn demote_primary(fixture: &Fixture, fenced: &Fenced, expect_replay: bool) {
    let anchor = lossless_anchor(fixture, fenced);
    let mut owner = RedbMaintenanceStorage::acquire_for_startup_recovery(
        fixture.database("primary"),
        fixture.root().join("primary-backups"),
    )
    .unwrap();
    assert!(
        anchor.fence.sequence() < anchor.handoff.sequence(),
        "the source committed receipts after its fence"
    );
    let store = fixture.database("primary");
    let replays = RedbMaintenanceStorage::demotion_journal_replays_for_test(&store);
    let point = owner
        .apply_demotion_to_attached_follower(
            anchor.handoff,
            anchor.published,
            ReplicationSourceHoldIdV1::new([1; 16]).unwrap(),
            &anchor.receipt,
        )
        .unwrap();
    assert_eq!(
        RedbMaintenanceStorage::demotion_journal_replays_for_test(&store) - replays,
        usize::from(expect_replay),
        "the journal replay branch"
    );
    let history = owner
        .read_attached_follower_history_state()
        .unwrap()
        .expect("the demoted store is an attached follower");
    assert_eq!(history.lineage(), anchor.published);
    assert_eq!(history.tail(), point);
    assert_eq!(
        history.tail().frontier().application(),
        CommitSequence::new(fenced.last_commit),
        "every commit acknowledged before the fence survives"
    );
    drop(owner);
    // The demoted store opens and validates as a follower.
    drop(oracle::follower(&fixture.database("primary")));
}

enum End {
    Stop,
    Kill,
}

fn end(child: &mut riffdb_testkit_server::process::ChildProcessController, how: &End) {
    match how {
        End::Stop => stop(child),
        End::Kill => {
            let exit = child.kill(std::time::Duration::from_secs(30)).unwrap();
            assert!(!exit.status.success());
        }
    }
}

/// A source fenced for a lossless switchover, its follower (when present)
/// attached before the fence, both ended as requested.
struct Fenced {
    lineage: ChangelogLineageV3,
    replication: String,
    request: ReplicationPromotionRequestV1,
    last_commit: u64,
    fence_administration: u64,
}

async fn fenced_primary(fixture: &Fixture, follower: Option<End>, primary_end: End) -> Fenced {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    assert!(workload::run(fixture, &mut client, &admin).await > 0);
    let fence_token =
        primary_fence::create_fence_capability_with_seed(&mut client, &admin, 9).await;
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([1; 16]).unwrap(),
    )
    .unwrap();
    let wire_target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(150),
                target: Some(wire_target.clone()),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered source hold");
    };
    let relay = match follower {
        Some(how) => {
            let relay = proxy::Proxy::start(fixture.channel("primary").await).await;
            let attached = relay.observe_attached_frame();
            fixture.configure_follower_via(lineage, &replication, relay.endpoint());
            let mut follower = fixture.start("follower", Some("follower"));
            tokio::time::timeout(std::time::Duration::from_secs(30), attached)
                .await
                .unwrap()
                .unwrap();
            end(&mut follower, &how);
            Some(relay)
        }
        None => None,
    };
    let last_commit = client
        .stats(
            v1::StatsRequest {
                request_id: request_id(151),
            },
            &admin,
        )
        .await
        .unwrap()
        .last_commit_sequence
        .unwrap();
    let fence_operation =
        ReplicationFenceOperationId::from_bytes(request_id(152).try_into().unwrap()).unwrap();
    let generation = ChangelogTransactionSequence::new(registered.registration_generation).unwrap();
    let fenced = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(153),
                operation_id: fence_operation.as_bytes().to_vec(),
                target: Some(wire_target),
                registration_generation: generation.get(),
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    let Some(v1::fence_replication_primary_response::Result::Receipt(fence_receipt)) =
        fenced.result
    else {
        panic!("the source fence commits");
    };
    drop(client);
    end(&mut primary, &primary_end);
    if let Some(relay) = relay {
        relay.shutdown().await;
    }
    Fenced {
        lineage,
        replication,
        request: ReplicationPromotionRequestV1::new_with_mode(
            ReplicationPromotionOperationId::from_bytes(request_id(154).try_into().unwrap())
                .unwrap(),
            fence_operation,
            target,
            generation,
            true,
        ),
        last_commit,
        fence_administration: fence_receipt.administration_sequence,
    }
}

/// A canonical lossless switchover anchor receipt for the fenced source.
struct Anchor {
    published: ChangelogLineageV3,
    receipt: Vec<u8>,
    handoff: ChangelogHistoryPointV3,
    fence: ChangelogHistoryPointV3,
}

/// Builds the anchor receipt a lossless promotion of a follower caught up to
/// the fenced source's tail would publish. The source evidence is read from a
/// copy of the source store, so the store under test is never opened here.
fn lossless_anchor(fixture: &Fixture, fenced: &Fenced) -> Anchor {
    let copy = tempfile::tempdir().unwrap();
    for entry in fs::read_dir(fixture.data_directory("primary")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file()
            && entry
                .file_name()
                .to_string_lossy()
                .starts_with("primary.redb")
        {
            fs::copy(entry.path(), copy.path().join(entry.file_name())).unwrap();
        }
    }
    let ports = open_primary(&copy.path().join("primary.redb"));
    let snapshot = ports.published_changelog_snapshot_v3().unwrap();
    // Opening the copy appends one lifecycle receipt of its own, so the
    // handoff is the receipt before the copy's tail: the source's own tail,
    // which a lossless successor applies through. It lies past the fence.
    let history = snapshot.authoritative_state_v3().unwrap().history();
    let mut receipts = snapshot
        .changelog_receipts_v3(fenced.lineage, history.minimum_resume())
        .unwrap();
    let (mut handoff, mut fence) = (None, None);
    for _ in 0..8192 {
        let Some(receipt) = receipts.next_receipt().unwrap() else {
            break;
        };
        let point = ChangelogHistoryPointV3::from_receipt(&receipt).unwrap();
        if point.frontier().administration().map(|s| s.get()) == Some(fenced.fence_administration) {
            fence = Some(point);
        }
        if point.sequence() < history.tail().sequence() {
            handoff = Some(point);
        }
    }
    let handoff = handoff.expect("the source tail is retained");
    let fence = fence.expect("the fence receipt is retained");
    assert!(fence.sequence() <= handoff.sequence());
    assert_eq!(
        handoff.sequence().get() + 1,
        history.tail().sequence().get()
    );
    let request = fenced.request;
    let evidence = snapshot
        .primary_fence_source_evidence_v1(
            PrimaryFenceRequestV1::new(
                RequestId::from_bytes(request_id(155).try_into().unwrap()).unwrap(),
                request.fence_operation_id(),
                request.target(),
                request.generation(),
            ),
            handoff,
        )
        .unwrap()
        .expect("the fenced source proves its fence");
    let selection = ReplicationPromotionSelectionV1::new_at_next_epoch(
        request,
        ReplicationFollowerStateV3::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            fenced.lineage,
            handoff,
            None,
        )
        .unwrap(),
        evidence,
    )
    .unwrap();
    let published = selection.published_lineage();
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        request,
        RequestId::from_bytes(request_id(156).try_into().unwrap()).unwrap(),
        AuditPrincipalV1::new(
            ActorId::new("offline-switchover-fixture").unwrap(),
            ActorKind::Human,
            capability_id(1),
            std::num::NonZeroU64::MIN,
        ),
        None,
        now(),
    );
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
    }
    attempt.record_selection(selection).unwrap();
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .unwrap();
    drop(receipts);
    drop(snapshot);
    drop(ports);
    // The native owner derives the record: on catalog V3 a switchover carries
    // a reference to the fact that minted its incarnation (ADR-0395).
    let record = RedbMaintenanceStorage::open_for_promotion_recovery(
        copy.path().join("primary.redb"),
        copy.path().join("backups"),
    )
    .unwrap()
    .promotion_record(attempt, now(), ServiceIngressKindV1::Grpc)
    .unwrap();
    let (_, receipt) =
        riffdb_storage_redb::encode_committed_promotion_anchor_receipt(&record).unwrap();
    Anchor {
        published,
        receipt,
        handoff,
        fence,
    }
}

fn follower_owner(fixture: &Fixture) -> RedbMaintenanceStorage {
    RedbMaintenanceStorage::acquire_for_startup_recovery(
        fixture.database("follower"),
        fixture.root().join("follower-backups"),
    )
    .unwrap()
}

fn uuid(bytes: &[u8; 16]) -> String {
    let hex = hex(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What an interrupted demotion recorded before the daemon stopped.
pub(super) struct ForgedDemotion {
    pub(super) fence_operation_id: String,
    pub(super) registration_generation: u64,
    pub(super) expected_handoff_sequence: u64,
    pub(super) receipt_hex: String,
    /// The daemon stopped after publishing the target role file and before
    /// removing the intent, rather than before converting the store.
    pub(super) role_published: bool,
}

/// Writes the role file and attachment intent a demotion leaves when the
/// daemon stops between persisting its intent and converting the store, or,
/// when `role_published`, between publishing its target role and removing
/// the intent.
pub(super) fn forge_interrupted_demotion(
    fixture: &Fixture,
    lineage: ChangelogLineageV3,
    replication: &str,
    forged: &ForgedDemotion,
) {
    let root = fixture.root();
    let credential = root.join("successor.token");
    write_private(&credential, replication.as_bytes());
    let database_id = lineage.database_id().to_string();
    let epoch = lineage.leadership_epoch().get();
    let hold_id = "01010101010101010101010101010101".to_owned();
    let point_hash = "11".repeat(32);
    let target_role = || Role::AttachedFollower {
        endpoint: fixture.endpoint("follower"),
        server_name: "127.0.0.1".to_owned(),
        trust_root: root.join("ca.crt").display().to_string(),
        credential_file: credential.display().to_string(),
        database: "default".to_owned(),
        database_id: database_id.clone(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: epoch + 1,
        hold_id: hold_id.clone(),
        demoted_from: Some(Box::new(Evidence {
            fence_operation_id: forged.fence_operation_id.clone(),
            previous_leadership_epoch: epoch,
            target_hold_id: hold_id.clone(),
            registration_generation: forged.registration_generation,
            handoff_sequence: forged.expected_handoff_sequence,
            handoff_history_hash: point_hash.clone(),
            handoff_application_sequence: None,
            handoff_administration_sequence: None,
            anchor_sequence: forged.expected_handoff_sequence + 1,
            anchor_history_hash: point_hash.clone(),
            anchor_application_sequence: None,
            anchor_administration_sequence: None,
        })),
    };
    // The role state names the primary's own store (ADR-0398 decision 4).
    let store_instance = riffdb_storage_redb::probe_store_identity(fixture.database("primary"))
        .unwrap()
        .and_then(|store| store.store_instance)
        .unwrap()
        .to_string();
    let role = if forged.role_published {
        target_role()
    } else {
        Role::DemotedStandby {
            database_id: database_id.clone(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: epoch,
            fence_operation_id: forged.fence_operation_id.clone(),
            target_hold_id: hold_id.clone(),
            registration_generation: forged.registration_generation,
            handoff_sequence: forged.expected_handoff_sequence,
            handoff_history_hash: point_hash.clone(),
        }
    };
    super::store_instance::write_role_state(
        &fixture
            .data_directory("primary")
            .join("replication-role-state-v1.json"),
        &store_instance,
        &role,
    );
    write_envelope(
        &fixture
            .data_directory("primary")
            .join("replication-attachment-intent-v1.json"),
        "riffdb.replication.attachment-intent/v1",
        "intent",
        &Intent {
            target_role: target_role(),
            expected_handoff_sequence: forged.expected_handoff_sequence,
            expected_handoff_history_hash: point_hash.clone(),
            expected_handoff_application_sequence: None,
            expected_handoff_administration_sequence: None,
            expected_anchor_sequence: forged.expected_handoff_sequence + 1,
            expected_anchor_history_hash: point_hash,
            expected_anchor_application_sequence: None,
            expected_anchor_administration_sequence: None,
            handoff_promotion_receipt_hex: forged.receipt_hex.clone(),
        },
    );
}

// The daemon's persisted demotion records, field for field in declaration
// order: the checksum covers their canonical JSON encoding.
#[derive(Serialize)]
pub(super) struct Evidence {
    fence_operation_id: String,
    previous_leadership_epoch: u64,
    target_hold_id: String,
    registration_generation: u64,
    handoff_sequence: u64,
    handoff_history_hash: String,
    handoff_application_sequence: Option<u64>,
    handoff_administration_sequence: Option<u64>,
    anchor_sequence: u64,
    anchor_history_hash: String,
    anchor_application_sequence: Option<u64>,
    anchor_administration_sequence: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub(super) enum Role {
    Primary {
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
    },
    DemotedStandby {
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
        fence_operation_id: String,
        target_hold_id: String,
        registration_generation: u64,
        handoff_sequence: u64,
        handoff_history_hash: String,
    },
    AttachedFollower {
        endpoint: String,
        server_name: String,
        trust_root: String,
        credential_file: String,
        database: String,
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
        hold_id: String,
        // Omitted when absent, as the daemon encodes it.
        #[serde(skip_serializing_if = "Option::is_none")]
        demoted_from: Option<Box<Evidence>>,
    },
}

#[derive(Serialize)]
struct Intent {
    target_role: Role,
    expected_handoff_sequence: u64,
    expected_handoff_history_hash: String,
    expected_handoff_application_sequence: Option<u64>,
    expected_handoff_administration_sequence: Option<u64>,
    expected_anchor_sequence: u64,
    expected_anchor_history_hash: String,
    expected_anchor_application_sequence: Option<u64>,
    expected_anchor_administration_sequence: Option<u64>,
    handoff_promotion_receipt_hex: String,
}

/// Writes `{schema, database_alias, <field>: value, crc32c_hex}`. The checksum
/// covers the compact encoding of the same object without it, in declaration
/// order, which is what the daemon recomputes after decoding the file.
pub(super) fn write_envelope(path: &Path, schema: &str, field: &str, value: &impl Serialize) {
    let encoded = serde_json::to_string(value).unwrap();
    let schema = serde_json::to_string(schema).unwrap();
    let canonical =
        format!("{{\"schema\":{schema},\"database_alias\":\"default\",\"{field}\":{encoded}}}");
    let file = format!(
        "{{\"schema\":{schema},\"database_alias\":\"default\",\"{field}\":{encoded},\"crc32c_hex\":\"{:08x}\"}}",
        crc32c(canonical.as_bytes())
    );
    write_private(path, file.as_bytes());
}

pub(super) fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

pub(super) fn write_private(path: &Path, bytes: &[u8]) {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}
