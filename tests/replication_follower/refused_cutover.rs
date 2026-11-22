//! A refused operator cutover leaves the store exactly as it found it. Every
//! precondition of a promotion or demotion cutover is decided before the store
//! is opened for writing, so a refusal writes no byte of the `.redb` file, its
//! format marker or any sibling.
// req: AFC-003
use super::{
    promoted_restart::{CutoverPending, cutover_pending_follower},
    refused_start::{assert_refused, assert_unchanged, snapshot, stopped_populated_primary},
    support::*,
};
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
    let root = fixture.root();
    let credential = root.join("successor.token");
    write_private(&credential, replication.as_bytes());
    let database_id = lineage.database_id().to_string();
    let epoch = lineage.leadership_epoch().get();
    let fence_operation_id = "018f0000-0000-7000-8000-0000000000f1".to_owned();
    let hold_id = "01010101010101010101010101010101".to_owned();
    let point_hash = "11".repeat(32);
    let target_role = Role::AttachedFollower {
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
            fence_operation_id: fence_operation_id.clone(),
            previous_leadership_epoch: epoch,
            target_hold_id: hold_id.clone(),
            registration_generation: 1,
            handoff_sequence: 1,
            handoff_history_hash: point_hash.clone(),
            handoff_application_sequence: None,
            handoff_administration_sequence: None,
            anchor_sequence: 2,
            anchor_history_hash: point_hash.clone(),
            anchor_application_sequence: None,
            anchor_administration_sequence: None,
        })),
    };
    write_envelope(
        &root.join("replication-role-state-v1.json"),
        "riffdb.replication.role-state/v1",
        "state",
        &Role::DemotedStandby {
            database_id,
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: epoch,
            fence_operation_id,
            target_hold_id: hold_id,
            registration_generation: 1,
            handoff_sequence: 1,
            handoff_history_hash: point_hash.clone(),
        },
    );
    write_envelope(
        &root.join("replication-attachment-intent-v1.json"),
        "riffdb.replication.attachment-intent/v1",
        "intent",
        &Intent {
            target_role,
            expected_handoff_sequence: 1,
            expected_handoff_history_hash: point_hash.clone(),
            expected_handoff_application_sequence: None,
            expected_handoff_administration_sequence: None,
            expected_anchor_sequence: 2,
            expected_anchor_history_hash: point_hash,
            expected_anchor_application_sequence: None,
            expected_anchor_administration_sequence: None,
            // Valid hex, not an encoded promotion receipt.
            handoff_promotion_receipt_hex: "00".to_owned(),
        },
    );
    let before = snapshot(root);
    assert_refused(&fixture, "primary", None);
    assert_unchanged(&before, &snapshot(root));
}

// The daemon's persisted demotion records, field for field in declaration
// order: the checksum covers their canonical JSON encoding.
#[derive(Serialize)]
struct Evidence {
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
enum Role {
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
fn write_envelope(path: &Path, schema: &str, field: &str, value: &impl Serialize) {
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

fn crc32c(bytes: &[u8]) -> u32 {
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

fn write_private(path: &Path, bytes: &[u8]) {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}
