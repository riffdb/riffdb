// req: CPC-003
//! ADR-0387 decision 11: a process kill at every control durability
//! boundary, before and after its commit, recovers with no second vote in one
//! term and no lost committed entry.
//!
//! Each case re-runs this test binary as a child that drives a one-voter
//! control plane (or, for the follower-only boundaries, the store directly)
//! over the redb control store and aborts at the armed boundary. The child
//! records each acknowledged effect, fsynced, before it continues; the parent
//! then reopens the store and restarts the control plane on it.

use std::fs;
use std::io::Write as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use riffdb_commit::{AdmissionAuthorityCell, ControlVoteCell, MonotonicLeaseClock};
use riffdb_replication::{
    ControlDesignationRequest, ControlPlane, ControlPlaneCells, ControlPlaneConfig,
    ControlPlaneError,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlEntryPayloadV1, ControlLogEntryV1,
    ControlLogIdV1, ControlMemberV1, ControlReplicationPolicyV1, ControlSnapshotV1,
    ControlStateMachineV1, ControlStorePort,
};
use riffdb_storage_redb::{
    ControlDurabilityBoundary as Boundary, ControlKillPhase as Phase, ControlKillPoint,
    RedbControlStore, RedbMaintenanceStorage,
};
use riffdb_types::{DatabaseId, LeadershipEpochV1};

const CHILD_ENV: &str = "RIFFDB_CONTROL_CRASH_CASE";
const DIR_ENV: &str = "RIFFDB_CONTROL_CRASH_DIR";
const BASE: u64 = 100;
const ATTEMPTS: usize = 8;

/// (boundary, occurrence) pairs the one-voter scenario crosses. Occurrence 1
/// of the vote and append are the seed; 2 are the library's first.
const PLANE_CASES: [(Boundary, u32); 11] = [
    (Boundary::SaveVote, 1),
    (Boundary::SaveVote, 2),
    (Boundary::Append, 1),
    (Boundary::Append, 2),
    (Boundary::Append, 4),
    (Boundary::SaveCommitted, 1),
    (Boundary::SaveCommitted, 3),
    (Boundary::Apply, 1),
    (Boundary::Apply, 4),
    (Boundary::SaveSnapshot, 1),
    (Boundary::Purge, 1),
];

/// Boundaries only a follower crosses, driven through the store directly.
const STORE_CASES: [Boundary; 2] = [Boundary::Truncate, Boundary::InstallSnapshot];

fn boundary_name(boundary: Boundary) -> &'static str {
    match boundary {
        Boundary::SaveVote => "save-vote",
        Boundary::Append => "append",
        Boundary::Truncate => "truncate",
        Boundary::Purge => "purge",
        Boundary::SaveCommitted => "save-committed",
        Boundary::Apply => "apply",
        Boundary::SaveSnapshot => "save-snapshot",
        Boundary::InstallSnapshot => "install-snapshot",
    }
}

fn parse_boundary(name: &str) -> Boundary {
    [
        Boundary::SaveVote,
        Boundary::Append,
        Boundary::Truncate,
        Boundary::Purge,
        Boundary::SaveCommitted,
        Boundary::Apply,
        Boundary::SaveSnapshot,
        Boundary::InstallSnapshot,
    ]
    .into_iter()
    .find(|boundary| boundary_name(*boundary) == name)
    .expect("known boundary")
}

fn cluster() -> ControlClusterIdV1 {
    ControlClusterIdV1::new([0x3c; 16]).unwrap()
}

fn init() -> ControlClusterInitV1 {
    ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
        cluster_id: cluster(),
        epoch_base: BASE,
        policy: ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
    }
}

fn config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        lease_duration: Duration::from_millis(800),
        election_timeout_min: Duration::from_millis(400),
        heartbeat_interval: Duration::from_millis(100),
        max_clock_rate_error_ppm: 50_000,
        snapshot_after_entries: 3,
        entries_kept_after_snapshot: 1,
    }
}

fn request() -> ControlDesignationRequest {
    ControlDesignationRequest {
        kind: ControlDesignationKindV1::Continue,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: BASE,
            transaction_sequence: 1,
            history_incarnation: 1,
            history_hash: [1; 32],
        },
        reports_digest: [2; 32],
        accepted_loss: false,
    }
}

fn cells() -> (ControlPlaneCells, Arc<ControlVoteCell>) {
    let vote = Arc::new(ControlVoteCell::new());
    (
        ControlPlaneCells {
            authority: Arc::new(AdmissionAuthorityCell::closed()),
            vote: vote.clone(),
            clock: Arc::new(MonotonicLeaseClock::new()),
        },
        vote,
    )
}

fn owner(dir: &Path) -> RedbMaintenanceStorage {
    RedbMaintenanceStorage::open(dir.join("database.redb"), dir.join("backups"))
        .expect("maintenance owner")
        .0
}

/// Appends one acknowledged effect durably before the child continues.
struct Progress(fs::File);

impl Progress {
    fn record(&mut self, line: &str) {
        writeln!(self.0, "{line}").unwrap();
        self.0.sync_all().unwrap();
    }
}

fn read_progress(dir: &Path) -> Vec<String> {
    fs::read_to_string(dir.join("progress"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

async fn wait(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting until {what}");
}

fn blank(term: u64, index: u64) -> ControlLogEntryV1 {
    ControlLogEntryV1 {
        log_id: ControlLogIdV1 { term, index },
        payload: ControlEntryPayloadV1::Blank,
    }
}

async fn plane_child(dir: &Path, point: ControlKillPoint) {
    let owner = owner(dir);
    let store = Arc::new(owner.create_control_store(cluster()).unwrap());
    store.arm_kill_point(point);
    let mut progress = Progress(fs::File::create(dir.join("progress")).unwrap());
    let member = ControlMemberV1::default();
    ControlPlane::seed_cluster(store.as_ref(), init(), member).unwrap();
    progress.record("seeded");
    let (cells, vote) = cells();
    let plane = ControlPlane::start(store.clone(), config(), cells)
        .await
        .unwrap();
    wait("leader", || plane.is_leader()).await;
    wait("init applied", || plane.applied().cluster_init.is_some()).await;
    wait("vote published", || vote.epoch().is_some()).await;
    progress.record(&format!("vote {}", vote.epoch().unwrap().get()));
    for _ in 0..ATTEMPTS {
        match plane.designate(request()).await {
            Ok(epoch) => progress.record(&format!("designated {}", epoch.get())),
            Err(ControlPlaneError::Refused(_)) => progress.record("refused"),
            Err(other) => panic!("unexpected {other:?}"),
        }
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    progress.record("done");
    plane.shutdown().await;
}

fn store_child(dir: &Path, point: ControlKillPoint) {
    let owner = owner(dir);
    let store = owner.create_control_store(cluster()).unwrap();
    let mut progress = Progress(fs::File::create(dir.join("progress")).unwrap());
    store
        .append(&(0..10).map(|index| blank(1, index)).collect::<Vec<_>>())
        .unwrap();
    let mut before = ControlStateMachineV1::default();
    before.apply(&blank(1, 0)).unwrap();
    store.save_state_machine(&before).unwrap();
    progress.record("prepared");
    store.arm_kill_point(point);
    match point.boundary {
        Boundary::Truncate => store
            .truncate_after(Some(ControlLogIdV1 { term: 1, index: 5 }))
            .unwrap(),
        _ => store.install_snapshot(&installed()).unwrap(),
    }
    progress.record("done");
}

fn installed() -> ControlSnapshotV1 {
    let mut state = ControlStateMachineV1::default();
    for index in 0..=7 {
        state.apply(&blank(2, index)).unwrap();
    }
    ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "control-2-7".to_owned(),
        state,
    }
}

/// The child entry point. A normal test run passes it trivially.
#[test]
fn control_crash_child() {
    let (Ok(case), Ok(dir)) = (std::env::var(CHILD_ENV), std::env::var(DIR_ENV)) else {
        return;
    };
    let mut parts = case.split(':');
    let boundary = parse_boundary(parts.next().unwrap());
    let phase = match parts.next().unwrap() {
        "before" => Phase::BeforeCommit,
        _ => Phase::AfterCommit,
    };
    let occurrence = parts.next().unwrap().parse().unwrap();
    let point = ControlKillPoint {
        boundary,
        phase,
        occurrence,
    };
    let dir = PathBuf::from(dir);
    if STORE_CASES.contains(&boundary) {
        store_child(&dir, point);
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(plane_child(&dir, point));
    }
}

fn run_child(dir: &Path, boundary: Boundary, phase: Phase, occurrence: u32) {
    let phase_name = match phase {
        Phase::BeforeCommit => "before",
        Phase::AfterCommit => "after",
    };
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "control_crash_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(
            CHILD_ENV,
            format!("{}:{phase_name}:{occurrence}", boundary_name(boundary)),
        )
        .env(DIR_ENV, dir)
        .output()
        .unwrap()
        .status;
    assert_eq!(
        status.signal(),
        Some(6),
        "{boundary:?} {phase:?} #{occurrence} must abort at the boundary, got {status:?}"
    );
}

fn temp() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    (dir, path)
}

async fn verify_plane_recovery(dir: &Path, case: &str) {
    let progress = read_progress(dir);
    assert!(
        !progress.contains(&"done".to_owned()),
        "{case}: the child was killed"
    );
    let owner = owner(dir);
    let store: Arc<RedbControlStore> = Arc::new(owner.open_control_store().unwrap());
    let seeded = progress.iter().any(|line| line == "seeded");
    let recovered_vote = store.read_vote().unwrap();
    let recovered = store.read_state_machine().unwrap();
    let observed_vote = progress
        .iter()
        .filter_map(|line| line.strip_prefix("vote "))
        .map(|epoch| epoch.parse::<u64>().unwrap())
        .max();
    let designated = progress
        .iter()
        .filter_map(|line| line.strip_prefix("designated "))
        .map(|epoch| epoch.parse::<u64>().unwrap())
        .max();
    let refused = progress.iter().filter(|line| *line == "refused").count() as u64;

    // A vote the node acted on is never lost.
    if let Some(observed) = observed_vote {
        let vote = recovered_vote.expect("an acknowledged vote is durable");
        assert!(BASE + vote.term >= observed, "{case}: vote went back");
    }
    // A committed, acknowledged entry is never lost.
    if let Some(epoch) = designated {
        assert_eq!(
            recovered
                .designation
                .map(|designation| designation.epoch.get()),
            Some(epoch),
            "{case}: an acknowledged designation was lost"
        );
    }
    assert!(
        recovered.refused_entries >= refused,
        "{case}: an applied entry was lost"
    );

    if !seeded {
        // Killed inside the seed: the store is unusable for a cluster and is
        // refused as already initialised, or is still empty and seeds again.
        let fresh = ControlPlane::seed_cluster(store.as_ref(), init(), ControlMemberV1::default());
        assert!(
            fresh.is_ok() || fresh == Err(ControlPlaneError::AlreadyInitialised),
            "{case}: {fresh:?}"
        );
    }

    // Restart: the node leads in a term above every recovered vote, never
    // reusing one, and still holds every acknowledged effect.
    let (cells, vote) = cells();
    let plane = ControlPlane::start(store.clone(), config(), cells)
        .await
        .unwrap();
    wait("restarted leader", || plane.is_leader()).await;
    wait("restarted init applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;
    let floor = recovered_vote.map_or(0, |vote| vote.term);
    wait("a new vote is published", || {
        vote.epoch().is_some_and(|epoch| epoch.get() > BASE + floor)
    })
    .await;
    let reopened = store.read_vote().unwrap().unwrap();
    assert!(reopened.term > floor, "{case}: a term was voted in twice");
    let applied = plane.applied();
    if let Some(epoch) = designated {
        assert!(applied.designation.unwrap().epoch.get() >= epoch, "{case}");
    }
    assert!(applied.refused_entries >= refused, "{case}");
    // And it keeps working: designating in the new term succeeds.
    let epoch = plane.designate(request()).await.unwrap();
    assert_eq!(
        epoch,
        LeadershipEpochV1::new(BASE + reopened.term).unwrap(),
        "{case}"
    );
    plane.shutdown().await;
}

fn verify_store_recovery(dir: &Path, boundary: Boundary, phase: Phase) {
    let progress = read_progress(dir);
    assert_eq!(
        progress,
        vec!["prepared".to_owned()],
        "{boundary:?} {phase:?}"
    );
    let owner = owner(dir);
    let store = owner.open_control_store().unwrap();
    let committed = phase == Phase::AfterCommit;
    match boundary {
        Boundary::Truncate => {
            let last = store.log_state().unwrap().last.unwrap().index;
            assert_eq!(last, if committed { 5 } else { 9 }, "{phase:?}");
        }
        _ => {
            let snapshot = store.read_snapshot().unwrap();
            let state = store.read_state_machine().unwrap();
            if committed {
                assert_eq!(snapshot, Some(installed()));
                assert_eq!(state, installed().state);
            } else {
                assert_eq!(snapshot, None);
                assert_eq!(
                    state.last_applied,
                    Some(ControlLogIdV1 { term: 1, index: 0 })
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_at_every_control_durability_boundary_recovers() {
    if std::env::var(CHILD_ENV).is_ok() {
        return;
    }
    for (boundary, occurrence) in PLANE_CASES {
        for phase in [Phase::BeforeCommit, Phase::AfterCommit] {
            let case = format!("{boundary:?} {phase:?} #{occurrence}");
            let (_guard, dir) = temp();
            run_child(&dir, boundary, phase, occurrence);
            verify_plane_recovery(&dir, &case).await;
        }
    }
    for boundary in STORE_CASES {
        for phase in [Phase::BeforeCommit, Phase::AfterCommit] {
            let (_guard, dir) = temp();
            run_child(&dir, boundary, phase, 1);
            verify_store_recovery(&dir, boundary, phase);
        }
    }
}
