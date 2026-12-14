// req: CPC-003, CPC-023
//! ADR-0387 decision 11: a process kill at every control durability
//! boundary, before and after its commit, recovers with no second vote in one
//! term and no lost committed entry. A joining node's initial membership
//! (ADR-0393 decision 5) is stored durably and is deleted in the very
//! transaction that applies a membership recording the node.
//!
//! Each case re-runs this test binary as a child that drives a one-voter
//! control plane (or, for the follower-only boundaries, a vote for another
//! candidate and store creation, the store directly) over the redb control
//! store and aborts at the armed boundary. The child
//! records each acknowledged effect, fsynced, before it continues; the parent
//! then reopens the store and restarts the control plane on it.

use std::collections::{BTreeMap, BTreeSet};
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
use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlEntryPayloadV1,
    ControlInitialMembershipV1, ControlLogEntryV1, ControlLogIdV1, ControlMemberV1,
    ControlMembershipV1, ControlNodeIdV1, ControlReplicationPolicyV1, ControlSnapshotV1,
    ControlStateMachineV1, ControlStorePort, ControlVoteV1,
};
use riffdb_storage_redb::{
    ControlDurabilityBoundary as Boundary, ControlKillPhase as Phase, ControlKillPoint,
    RedbControlStore, RedbMaintenanceStorage, arm_control_store_create_kill, control_store_path,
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

/// Boundaries driven through the store directly: those only a follower
/// crosses, and a vote for another candidate.
const STORE_CASES: [Boundary; 5] = [
    Boundary::SaveVote,
    Boundary::Truncate,
    Boundary::InstallSnapshot,
    Boundary::SaveInitialMembership,
    Boundary::Apply,
];

/// The three crossings of store creation.
const CREATE_PHASES: [Phase; 4] = [
    Phase::BeforeCommit,
    Phase::AfterCommit,
    Phase::AfterLink,
    Phase::AfterPublish,
];

fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::BeforeCommit => "before",
        Phase::AfterCommit => "after",
        Phase::AfterLink => "linked",
        Phase::AfterPublish => "published",
    }
}

fn parse_phase(name: &str) -> Phase {
    CREATE_PHASES
        .into_iter()
        .find(|phase| phase_name(*phase) == name)
        .expect("known phase")
}

/// A candidate other than this node.
fn candidate() -> ControlNodeIdV1 {
    ControlNodeIdV1::new(0xa).unwrap()
}

fn other_vote() -> ControlVoteV1 {
    ControlVoteV1 {
        term: 7,
        node_id: candidate(),
        committed: false,
    }
}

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
        Boundary::SaveInitialMembership => "save-initial-membership",
        Boundary::PeerHighWater => "peer-high-water",
        Boundary::Create => "create",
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
        Boundary::SaveInitialMembership,
        Boundary::Create,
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
    let store = Arc::new(
        owner
            .create_control_store(node_entropy(), cluster())
            .unwrap(),
    );
    store.arm_kill_point(point);
    let mut progress = Progress(fs::File::create(dir.join("progress")).unwrap());
    let member = https_member();
    ControlPlane::seed_cluster(store.as_ref(), init(), member).unwrap();
    progress.record("seeded");
    let (cells, vote) = cells();
    let plane = ControlPlane::start(store.clone(), config(), cells)
        .await
        .unwrap();
    plane.set_generation_serving(true);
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
    // The snapshot and its purge follow the designations; the armed kill
    // lands while waiting for them.
    wait("the log is purged", || {
        store
            .log_state()
            .is_ok_and(|state| state.last_purged.is_some())
    })
    .await;
    progress.record("done");
    plane.shutdown().await;
}

fn store_child(dir: &Path, point: ControlKillPoint) {
    let owner = owner(dir);
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .unwrap();
    let mut progress = Progress(fs::File::create(dir.join("progress")).unwrap());
    store
        .append(&(0..10).map(|index| blank(1, index)).collect::<Vec<_>>())
        .unwrap();
    let mut before = ControlStateMachineV1::default();
    before.apply(&blank(1, 0)).unwrap();
    store.save_state_machine(&before).unwrap();
    let me = store.identity().node_id;
    if point.boundary == Boundary::Apply {
        assert!(store.save_initial_membership(&initial(me)).unwrap());
    }
    progress.record("prepared");
    store.arm_kill_point(point);
    match point.boundary {
        Boundary::SaveVote => store.save_vote(&other_vote()).unwrap(),
        Boundary::Truncate => store
            .truncate_after(Some(ControlLogIdV1 { term: 1, index: 5 }))
            .unwrap(),
        Boundary::SaveInitialMembership => {
            assert!(store.save_initial_membership(&initial(me)).unwrap());
        }
        Boundary::Apply => store.save_state_machine(&recording(me)).unwrap(),
        _ => store.install_snapshot(&installed()).unwrap(),
    }
    progress.record("done");
}

fn create_child(dir: &Path, phase: Phase) {
    let owner = owner(dir);
    arm_control_store_create_kill(phase);
    let _store = owner.create_control_store(node_entropy(), cluster());
    fs::write(dir.join("progress"), "done\n").unwrap();
}

/// A membership whose voter is `candidate()` and which records `me`.
fn added(me: ControlNodeIdV1) -> ControlMembershipV1 {
    ControlMembershipV1::new(
        vec![BTreeSet::from([candidate()])],
        BTreeMap::from([(candidate(), https_member()), (me, https_member())]),
    )
    .unwrap()
}

fn initial(me: ControlNodeIdV1) -> ControlInitialMembershipV1 {
    ControlInitialMembershipV1 {
        cluster_id: cluster(),
        membership: added(me),
    }
}

/// The applied state after the first membership entry recording `me`.
fn recording(me: ControlNodeIdV1) -> ControlStateMachineV1 {
    let mut state = ControlStateMachineV1::default();
    state.apply(&blank(1, 0)).unwrap();
    state
        .apply(&ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 1, index: 1 },
            payload: ControlEntryPayloadV1::Membership(added(me)),
        })
        .unwrap();
    state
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
    let kind = parts.next().unwrap();
    let boundary = parse_boundary(parts.next().unwrap());
    let phase = parse_phase(parts.next().unwrap());
    let occurrence = parts.next().unwrap().parse().unwrap();
    let point = ControlKillPoint {
        boundary,
        phase,
        occurrence,
    };
    let dir = PathBuf::from(dir);
    if kind == "create" {
        create_child(&dir, phase);
    } else if kind == "store" {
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

fn run_child(dir: &Path, kind: &str, boundary: Boundary, phase: Phase, occurrence: u32) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "control_crash_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(
            CHILD_ENV,
            format!(
                "{kind}:{}:{}:{occurrence}",
                boundary_name(boundary),
                phase_name(phase)
            ),
        )
        .env(DIR_ENV, dir)
        .output()
        .unwrap()
        .status;
    assert_eq!(
        status.signal(),
        Some(6),
        "{kind} {boundary:?} {phase:?} #{occurrence} must abort at the boundary, got {status:?}"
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
        let fresh = ControlPlane::seed_cluster(store.as_ref(), init(), https_member());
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
    plane.set_generation_serving(true);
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
        Boundary::SaveVote => {
            // A vote for another candidate, once durable, is the vote of its
            // term: the node can never vote for a second candidate in it.
            let expected = committed.then(other_vote);
            assert_eq!(store.read_vote().unwrap(), expected, "{phase:?}");
        }
        Boundary::Truncate => {
            let last = store.log_state().unwrap().last.unwrap().index;
            assert_eq!(last, if committed { 5 } else { 9 }, "{phase:?}");
        }
        Boundary::SaveInitialMembership => {
            let me = store.identity().node_id;
            let expected = committed.then(|| initial(me));
            assert_eq!(
                store.read_initial_membership().unwrap(),
                expected,
                "{phase:?}"
            );
        }
        Boundary::Apply => {
            // The record is deleted in the transaction that applies the
            // membership recording the node: never both, never neither.
            let me = store.identity().node_id;
            let state = store.read_state_machine().unwrap();
            let stored = store.read_initial_membership().unwrap();
            if committed {
                assert_eq!(state, recording(me));
                assert_eq!(stored, None);
                assert!(!store.save_initial_membership(&initial(me)).unwrap());
                assert_eq!(store.read_initial_membership().unwrap(), None);
            } else {
                assert_eq!(state.membership_log_id, None);
                assert_eq!(stored, Some(initial(me)));
            }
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
            run_child(&dir, "plane", boundary, phase, occurrence);
            verify_plane_recovery(&dir, &case).await;
        }
    }
    for boundary in STORE_CASES {
        for phase in [Phase::BeforeCommit, Phase::AfterCommit] {
            let (_guard, dir) = temp();
            run_child(&dir, "store", boundary, phase, 1);
            verify_store_recovery(&dir, boundary, phase);
        }
    }
    for phase in CREATE_PHASES {
        let (_guard, dir) = temp();
        run_child(&dir, "create", Boundary::Create, phase, 1);
        verify_create_recovery(&dir, phase);
    }
}

/// A kill inside creation leaves either no store, and creation succeeds
/// again, or the complete store, which opens with its identity.
fn verify_create_recovery(dir: &Path, phase: Phase) {
    assert!(
        read_progress(dir).is_empty(),
        "{phase:?}: the child was killed"
    );
    let path = control_store_path(&dir.join("database.redb"));
    let owner = owner(dir);
    if path.exists() {
        let store = owner
            .open_control_store()
            .unwrap_or_else(|error| panic!("{phase:?}: a published store must open: {error:?}"));
        assert_eq!(store.identity().cluster_id, cluster(), "{phase:?}");
        drop(store);
        let mut staging = path.clone().into_os_string();
        staging.push(".creating");
        assert!(
            !PathBuf::from(staging).exists(),
            "{phase:?}: opening removes a creation's leftover staging link"
        );
        assert_eq!(
            owner
                .create_control_store(node_entropy(), cluster())
                .unwrap_err()
                .kind(),
            StorageErrorKind::RequestConflict,
            "{phase:?}"
        );
    } else {
        assert!(
            !matches!(phase, Phase::AfterLink | Phase::AfterPublish),
            "{phase:?}: a published store vanished"
        );
        let store = owner
            .create_control_store(node_entropy(), cluster())
            .unwrap_or_else(|error| {
                panic!("{phase:?}: an abandoned creation must not block creation: {error:?}")
            });
        let identity = store.identity();
        drop(store);
        assert_eq!(owner.open_control_store().unwrap().identity(), identity);
    }
}

/// Test-supplied node entropy; the production caller samples the OS source.
fn node_entropy() -> riffdb_storage_api::control_store::ControlNodeEntropyV1 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes(
        NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes(),
    )
}

/// A member reached over TLS, as every recorded member is.
fn https_member() -> ControlMemberV1 {
    ControlMemberV1 {
        endpoint: "https://node.example.com:7443".to_owned(),
        ..ControlMemberV1::default()
    }
}
