//! Out-of-band rollback detection for control-plane members (ADR-0387
//! Amendment 10, WP-987, REP-005).
//!
//! Proves both detection layers on a single-disk deployment with no second
//! volume and no external service:
//! 1. Directory-level rollback (restoring `<data_dir>` from an older copy while
//!    `<backup_root>/.maintenance/` remains intact) is refused at start by the
//!    same-disk external monotonic counter before the member votes,
//!    acknowledges, or serves.
//! 2. Whole-node / VM-snapshot rollback (restoring both `<data_dir>` and
//!    `<backup_root>/.maintenance/` together from an older copy) is refused at
//!    start by peer-held per-member high-water marks before the member votes,
//!    acknowledges, or serves, and recovers cleanly via `member replace`.
// req: REP-005

use super::failover::{LEARNER, Voters, name, released_on};
use super::membership::change;
use super::switchover::switchover;
use super::*;
use std::path::{Path, PathBuf};

/// Recursively copies `src` into `dst` (creating `dst` and preserving
/// directory/file permissions), failing if any entry cannot be copied.
fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let target = dst.join(entry.file_name());
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            copy_tree(&path, &target);
        } else if file_type.is_file() {
            std::fs::copy(&path, &target).unwrap();
        }
    }
    let perms = std::fs::metadata(src).unwrap().permissions();
    std::fs::set_permissions(dst, perms).unwrap();
}

/// Replaces `dst` completely with a recursive copy of `src`.
fn restore_tree(src: &Path, dst: &Path) {
    if dst.exists() {
        std::fs::remove_dir_all(dst).unwrap();
    }
    copy_tree(src, dst);
}

fn backup_dir(voters: &Voters, id: u64) -> PathBuf {
    voters.fixture.root().join(format!("{}-backups", name(id)))
}

async fn await_applied(voters: &Voters, id: u64, min_seq: u64, deadline: Instant) {
    let mut backoff = PollBackoff::new();
    loop {
        if let Some(mut client) = voters.fixture.try_client(name(id)).await
            && let Ok(stats) = client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &voters.admin,
                )
                .await
            && stats.last_commit_sequence.unwrap_or(0) >= min_seq
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {id} did not reach applied_frontier >= {min_seq}"
        );
        backoff.pause_async().await;
    }
}

async fn await_primary_serving(voters: &Voters, id: u64, deadline: Instant) {
    let mut backoff = PollBackoff::new();
    loop {
        if let Ok(Ok(status)) = super::membership::answer(voters, id, None).await
            && status.designated_node_id == id
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {id} did not become serving primary"
        );
        backoff.pause_async().await;
    }
}

async fn switchover_settled(
    voters: &Voters,
    from: u64,
    target: u64,
    deadline: Instant,
) -> v1::ClusterStatus {
    let mut backoff = PollBackoff::new();
    let status = loop {
        assert!(
            Instant::now() < deadline,
            "switchover {from} -> {target} timed out"
        );
        match switchover(voters, from, target, fresh_request_id()).await {
            Ok(Ok(status)) if status.designated_node_id == target => break status,
            Ok(Ok(_)) => backoff.pause_async().await,
            Ok(Err(
                v1::ClusterRefusal::TargetBehind
                | v1::ClusterRefusal::InProgress
                | v1::ClusterRefusal::NotLeader,
            )) => backoff.pause_async().await,
            Ok(Err(other)) => panic!("switchover {from} -> {target} refused: {other:?}"),
            Err(error) => {
                let kind = error.public_error().map(|p| p.kind());
                if matches!(
                    kind,
                    Some(
                        riffdb_errors::PublicErrorKind::StorageUnavailable
                            | riffdb_errors::PublicErrorKind::OutcomeUnknown
                    )
                ) {
                    backoff.pause_async().await;
                } else {
                    panic!("switchover {from} -> {target} failed: {error:?}");
                }
            }
        }
    };
    await_primary_serving(voters, target, deadline).await;
    status
}

/// ADR-0387 Amendment 10 item 1 & 5: restoring a member's data directory from
/// an older copy while `<backup_root>/.maintenance/` on the same disk retains
/// the advanced rollback counter is refused at start with typed
/// `control_plane_rollback_detected` before the member votes, acknowledges,
/// or serves (including when peers are offline).
// req: REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_rollback_of_a_member_is_refused_before_it_votes_acknowledges_or_serves() {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x91).await;
    voters.form(&[], deadline).await;

    let before_seq = released_on(&voters, 1, 0x11, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 2, before_seq, deadline).await;
    await_applied(&voters, 3, before_seq, deadline).await;

    // Stop node 2 cleanly and take an out-of-band snapshot of ONLY its data
    // directory (leaving its same-disk backup/maintenance root untouched).
    voters.stop(2);
    let data_dir_2 = voters.fixture.data_directory(name(2));
    let snapshot_data_2 = voters.fixture.root().join("snapshot-node2-data");
    copy_tree(&data_dir_2, &snapshot_data_2);

    // Restart node 2, advance the term/designation via switchover to node 2
    // and back to node 1, and commit further quorum-acknowledged writes so
    // node 2's control store and same-disk rollback counter advance.
    voters.start(2, &[]);
    expect_line(voters.node(2), "riffdbd-ready-v1\t", deadline);
    let after_switch = switchover_settled(&voters, 1, 2, deadline).await;
    assert_eq!(after_switch.designated_node_id, 2);
    let seq_on_2 = released_on(&voters, 2, 0x12, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 1, seq_on_2, deadline).await;
    await_applied(&voters, 3, seq_on_2, deadline).await;
    let back_to_1 = switchover_settled(&voters, 2, 1, deadline).await;
    assert_eq!(back_to_1.designated_node_id, 1);
    let seq_on_1 = released_on(&voters, 1, 0x13, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 2, seq_on_1, deadline).await;

    // Stop node 2, restore ONLY its data directory from the earlier snapshot
    // (same-disk `<backup_root>/.maintenance/control-rollback.v1` stays at the
    // higher counter), and also stop peers to prove Layer 1 refuses offline.
    voters.stop(2);
    voters.stop(1);
    voters.stop(3);
    restore_tree(&snapshot_data_2, &data_dir_2);

    let process = voters.spawn(2, &[]);
    assert_eq!(
        expect_refused_start(process, deadline),
        "riffdbd-test-failure-v1\tkind=config reason=control_plane_rollback_detected",
        "directory-level rollback must be refused at start before voting, acknowledging, or serving"
    );
}

/// ADR-0387 Amendment 10 item 2 & 5: restoring a member's ENTIRE node state
/// (both `<data_dir>` and `<backup_root>/.maintenance/`, modelling a whole-disk
/// or VM snapshot rollback on a single-disk deployment) is refused at start via
/// peer-held high-water marks before the member votes, acknowledges, or serves,
/// persists the rollback quarantine marker across subsequent restarts, and
/// recovers cleanly via `ReplaceVoter` (`member replace`).
// req: REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whole_node_rollback_of_a_member_is_refused_by_peer_high_water_marks_before_it_votes_acknowledges_or_serves()
 {
    use v1::change_cluster_request::Change;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(0x92).await;
    voters.form(&[], deadline).await;

    let before_seq = released_on(&voters, 1, 0x21, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 2, before_seq, deadline).await;
    await_applied(&voters, 3, before_seq, deadline).await;
    await_applied(&voters, LEARNER, before_seq, deadline).await;

    // Stop node 2 cleanly and snapshot the ENTIRE node disk state: data
    // directory, maintenance/backup directory, and projections directory
    // (modelling a whole-disk / VM snapshot rollback).
    voters.stop(2);
    let data_dir_2 = voters.fixture.data_directory(name(2));
    let backup_dir_2 = backup_dir(&voters, 2);
    let projections_dir_2 = voters.fixture.projections(name(2));
    let snapshot_data_2 = voters.fixture.root().join("whole-snapshot-node2-data");
    let snapshot_backup_2 = voters.fixture.root().join("whole-snapshot-node2-backups");
    let snapshot_proj_2 = voters
        .fixture
        .root()
        .join("whole-snapshot-node2-projections");
    copy_tree(&data_dir_2, &snapshot_data_2);
    copy_tree(&backup_dir_2, &snapshot_backup_2);
    if projections_dir_2.exists() {
        copy_tree(&projections_dir_2, &snapshot_proj_2);
    }

    // Restart node 2, advance term/designation and quorum-acknowledged writes
    // so live voters record node 2's higher voted term, counter, and acked
    // frontier in their peer high-water marks.
    voters.start(2, &[]);
    expect_line(voters.node(2), "riffdbd-ready-v1\t", deadline);
    let after_switch = switchover_settled(&voters, 1, 2, deadline).await;
    assert_eq!(after_switch.designated_node_id, 2);
    let seq_on_2 = released_on(&voters, 2, 0x22, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 1, seq_on_2, deadline).await;
    await_applied(&voters, 3, seq_on_2, deadline).await;
    let back_to_1 = switchover_settled(&voters, 2, 1, deadline).await;
    assert_eq!(back_to_1.designated_node_id, 1);
    let seq_on_1 = released_on(&voters, 1, 0x23, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 2, seq_on_1, deadline).await;
    await_applied(&voters, 3, seq_on_1, deadline).await;
    await_applied(&voters, LEARNER, seq_on_1, deadline).await;

    // Stop node 2 and roll back the ENTIRE node (data + maintenance/backups + projections).
    voters.stop(2);
    restore_tree(&snapshot_data_2, &data_dir_2);
    restore_tree(&snapshot_backup_2, &backup_dir_2);
    if snapshot_proj_2.exists() {
        restore_tree(&snapshot_proj_2, &projections_dir_2);
    } else if projections_dir_2.exists() {
        std::fs::remove_dir_all(&projections_dir_2).unwrap();
    }

    // Starting the rolled-back node against live voters 1 & 3 must refuse start
    // via peer-held high-water marks before voting, acknowledging, or serving.
    let process = voters.spawn(2, &[]);
    assert_eq!(
        expect_refused_start(process, deadline),
        "riffdbd-test-failure-v1\tkind=config reason=control_plane_rollback_detected",
        "whole-node rollback must be refused at start by peer high-water marks"
    );

    // A second restart attempt must ALSO refuse immediately (quarantine marker
    // persisted on disk) — no override exists.
    let process_again = voters.spawn(2, &[]);
    assert_eq!(
        expect_refused_start(process_again, deadline),
        "riffdbd-test-failure-v1\tkind=config reason=control_plane_rollback_detected",
        "rolled-back member must remain quarantined across restarts"
    );

    // Clean recovery via `member replace` (`ReplaceVoter` 2 -> LEARNER 4):
    // cluster replaces the rolled-back voter and continues committing writes.
    let mut backoff = PollBackoff::new();
    let replaced = loop {
        assert!(Instant::now() < deadline, "ReplaceVoter timed out");
        match change(
            &voters,
            1,
            Some(Change::ReplaceVoter(v1::ClusterVoterReplacement {
                voter_node_id: 2,
                learner_node_id: LEARNER,
            })),
        )
        .await
        {
            Ok(status) => break status,
            Err(v1::ClusterRefusal::LearnerBehind | v1::ClusterRefusal::InProgress) => {
                backoff.pause_async().await;
            }
            Err(other) => panic!("ReplaceVoter refused: {other:?}"),
        }
    };
    let voter_ids: Vec<u64> = replaced
        .members
        .iter()
        .filter(|member| member.voter)
        .map(|member| member.node_id)
        .collect();
    assert_eq!(voter_ids, vec![1, 3, LEARNER]);

    let final_seq = released_on(&voters, 1, 0x24, deadline)
        .await
        .commit_sequence
        .expect("released commit sequence");
    await_applied(&voters, 3, final_seq, deadline).await;
    await_applied(&voters, LEARNER, final_seq, deadline).await;
}
