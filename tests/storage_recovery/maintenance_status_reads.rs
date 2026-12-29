//! Maintenance and migration status reads while long maintenance holds the
//! maintenance slot (`ADR-0389`), over real daemons.
//!
//! The primary is the cutover fixture daemon, which holds an online backup
//! inside its artifact build, or a promotion inside its cutover, at a barrier
//! until the test releases it. Nothing here waits on a timer: every step is a
//! barrier marker, an RPC result, or a bounded poll of one.

use super::*;

const BACKUP_HELD: &str = "reached.OnlineBackupArtifactBuild";
const BACKUP_RELEASE: &str = "release.OnlineBackupArtifactBuild";
const PROMOTION_HELD: &str = "reached.PromotionCutover";
const PROMOTION_RELEASE: &str = "release.PromotionCutover";

/// Candidate bundle, migration bundle and migration hash of the Gate A
/// migration from v1 to v2.
fn gate_a_artifacts() -> (
    riffdb_contract_ir::ContractBundle,
    riffdb_contract_ir::ContractBundle,
    [Vec<u8>; 3],
) {
    let parent = compile_contract_source(GATE_A_V1).expect("compile v1");
    let candidate = compile_contract_successor(GATE_A_V2, &parent).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &parent, &candidate).expect("compile migration");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(parent.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(candidate.clone()).expect("v2"),
        migration,
    )
    .expect("plan");
    let artifacts = [
        candidate.canonical_bytes().to_vec(),
        plan.canonical_migration_bundle().to_vec(),
        plan.migration_bundle_hash().as_bytes().to_vec(),
    ];
    (parent, candidate, artifacts)
}

fn online_apply(
    artifacts: &[Vec<u8>; 3],
    operation: ContractMigrationOperationId,
) -> v1::ApplyContractMigrationRequest {
    v1::ApplyContractMigrationRequest {
        request_id: next_request_id(),
        operation_id: operation.as_bytes().to_vec(),
        candidate_bundle: artifacts[0].clone(),
        migration_bundle: artifacts[1].clone(),
        confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
        confirmed_migration_hash: artifacts[2].clone(),
        offline: false,
    }
}

/// `GetContractMigrationOperation` on `client`, for `operation` or, with
/// `None`, the active or latest one.
async fn migration_status(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: Option<ContractMigrationOperationId>,
) -> Result<Option<v1::ContractMigrationOperation>, Option<PublicErrorKind>> {
    match client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: operation.map_or_else(Vec::new, |id| id.as_bytes().to_vec()),
            },
            meta,
        )
        .await
    {
        Ok(response) => Ok(match response.result {
            Some(v1::get_contract_migration_operation_response::Result::Found(found)) => {
                Some(found)
            }
            _ => None,
        }),
        Err(error) => Err(error.public_error().map(|public| public.kind())),
    }
}

/// `GetOfflineMaintenanceOperation` on `client`.
async fn maintenance_status(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: &[u8],
) -> Result<Option<v1::OfflineMaintenanceOperation>, Option<PublicErrorKind>> {
    match client
        .get_offline_maintenance_operation(
            v1::GetOfflineMaintenanceOperationRequest {
                request_id: next_request_id(),
                operation_id: operation.to_vec(),
            },
            meta,
        )
        .await
    {
        Ok(response) => Ok(match response.result {
            Some(v1::get_offline_maintenance_operation_response::Result::Found(found)) => {
                Some(found)
            }
            _ => None,
        }),
        Err(error) => Err(error.public_error().map(|public| public.kind())),
    }
}

/// The order in which an online migration's receipt moves forward. A cutover
/// that overruns its budget defers back to catching up, so the two share one
/// rank; paused and backfilling share one for the same reason.
fn online_rank(operation: &v1::ContractMigrationOperation) -> u8 {
    use v1::OnlineContractMigrationPhase as P;
    match P::try_from(operation.online_phase).expect("online phase") {
        P::Unspecified | P::Snapshotting => 0,
        P::Backfilling | P::Paused => 1,
        // A withdrawn proposal returns to catching up, so it shares the rank.
        P::CatchingUp | P::CuttingOver | P::Proposed | P::Activating => 2,
        P::Complete | P::FailedClosed | P::Aborted => 3,
    }
}

/// What every completed status read has reported so far: whether the
/// operation was found, the highest phase rank, and the highest backfill
/// progress (checked and changed rows).
#[derive(Default)]
struct CompletedReads {
    found: std::sync::atomic::AtomicBool,
    rank: std::sync::atomic::AtomicU8,
    checked_rows: AtomicU64,
    changed_rows: AtomicU64,
}

/// Starts polling `operation` from two concurrent clients, before it is
/// applied, until it is terminal. Every read must return nothing (only
/// before any completed read found it) or a whole published receipt, and
/// none may report an earlier phase or less backfill progress than a read
/// that completed before it started.
async fn start_never_backward_pollers(
    fixture: &ClusterFixture,
    role: &str,
    meta: &CallMetadata,
    operation: ContractMigrationOperationId,
) -> Vec<tokio::task::JoinHandle<(v1::ContractMigrationOperation, u32)>> {
    let completed = Arc::new(CompletedReads::default());
    let mut pollers = Vec::new();
    for _ in 0..2 {
        let mut client = fixture.client(role).await;
        let meta = meta.clone();
        let completed = Arc::clone(&completed);
        pollers.push(tokio::spawn(async move {
            let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
            let mut reads = 0_u32;
            loop {
                let found_before = completed.found.load(Ordering::Acquire);
                let rank_floor = completed.rank.load(Ordering::Acquire);
                let checked_floor = completed.checked_rows.load(Ordering::Acquire);
                let changed_floor = completed.changed_rows.load(Ordering::Acquire);
                // An exact operation ID with no published receipt has no
                // lineage to authorize against, so its absence is answered as
                // AuthorizationDenied, like any operation the caller cannot see.
                let observed = match migration_status(&mut client, &meta, Some(operation)).await
                {
                    Err(Some(PublicErrorKind::AuthorizationDenied)) => None,
                    other => other.expect("a status read answers while the migration runs"),
                };
                assert!(
                    std::time::Instant::now() < deadline,
                    "the online migration never finished"
                );
                let Some(observed) = observed else {
                    assert!(
                        !found_before,
                        "a status read lost a migration an earlier read had found"
                    );
                    tokio::task::yield_now().await;
                    continue;
                };
                reads += 1;
                assert_eq!(observed.operation_id, operation.as_bytes().to_vec());
                let rank = online_rank(&observed);
                assert!(
                    rank >= rank_floor,
                    "a status read reported online phase {} (rank {rank}) after a completed read reported rank {rank_floor}",
                    observed.online_phase
                );
                assert!(
                    observed.checked_rows >= checked_floor
                        && observed.changed_rows >= changed_floor,
                    "a status read reported less backfill progress ({} checked, {} changed) than a completed read ({checked_floor}, {changed_floor})",
                    observed.checked_rows,
                    observed.changed_rows
                );
                completed.found.store(true, Ordering::Release);
                completed.rank.fetch_max(rank, Ordering::AcqRel);
                completed
                    .checked_rows
                    .fetch_max(observed.checked_rows, Ordering::AcqRel);
                completed
                    .changed_rows
                    .fetch_max(observed.changed_rows, Ordering::AcqRel);
                if rank == 3 {
                    return (observed, reads);
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    pollers
}

/// Waits for the pollers of [`start_never_backward_pollers`] and returns the
/// terminal observation.
async fn finish_never_backward_pollers(
    pollers: Vec<tokio::task::JoinHandle<(v1::ContractMigrationOperation, u32)>>,
) -> v1::ContractMigrationOperation {
    let mut last = None;
    for poller in pollers {
        let (observed, reads) = poller.await.expect("poller");
        assert!(reads > 0);
        last = Some(observed);
    }
    let last = last.expect("terminal observation");
    assert_eq!(
        last.online_phase,
        v1::OnlineContractMigrationPhase::Complete as i32
    );
    assert_eq!(last.phase, v1::ContractMigrationPhase::Succeeded as i32);
    last
}

/// A primary that has completed one online migration and, once
/// [`HeldBackup::hold_backup`] returns, holds an online backup inside its
/// artifact build.
struct HeldBackup {
    fixture: ClusterFixture,
    hold_dir: PathBuf,
    primary: ChildProcessController,
    client: RiffDbClient,
    admin: CallMetadata,
    app: CallMetadata,
    migration: ContractMigrationOperationId,
    backup: Vec<u8>,
}

impl HeldBackup {
    async fn start(label: &str, seed: u8) -> Self {
        Self::start_with(label, seed, false).await
    }

    /// As [`Self::start`]; with `terminal_holds`, the daemon also holds an
    /// online backup and an online scrub just after renaming its terminal
    /// receipt, once each, until released.
    async fn start_with(label: &str, seed: u8, terminal_holds: bool) -> Self {
        let fixture = ClusterFixture::new(label);
        let hold_dir = fixture.root.path().join("status-holds");
        let cutover_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&hold_dir).expect("create hold dir");
        fs::create_dir_all(&cutover_dir).expect("create cutover dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (_lineage, admin) = fixture.seed_primary_bootstrap();
        let hold = hold_dir.to_str().expect("hold dir path").to_owned();
        let mut env = vec![("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR", hold.as_str())];
        if terminal_holds {
            env.push(("RIFFDB_MAINTENANCE_TERMINAL_HOLDS", "1"));
        }
        let primary = fixture.start_cutover_fixture(&cutover_dir, &env);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
        let (parent, candidate, artifacts) = gate_a_artifacts();
        let app = create_union_capability(
            &mut client,
            &admin,
            GATE_A_LINEAGE,
            &parent,
            &candidate,
            seed,
        )
        .await;
        for id in 1..=20_u64 {
            exec_save_row(&mut client, &app, Some(1), id, (id * 3) as i64).await;
        }
        let migration = operation_id(seed.wrapping_add(1));
        let accepted = client
            .apply_contract_migration(online_apply(&artifacts, migration), &app)
            .await
            .expect("online migration accepted");
        assert_eq!(
            accepted.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );
        wait_for_migration_terminal(&mut client, &app, migration).await;
        Self {
            fixture,
            hold_dir,
            primary,
            client,
            admin,
            app,
            migration,
            backup: Vec::new(),
        }
    }

    /// Starts an online backup and waits until it is held inside its
    /// artifact build.
    async fn hold_backup(mut self) -> Self {
        self.backup = next_request_id();
        let started = self
            .client
            .create_offline_backup(
                v1::CreateOfflineBackupRequest {
                    request_id: next_request_id(),
                    operation_id: self.backup.clone(),
                    backup_name: "status-held-backup".into(),
                },
                &self.admin,
            )
            .await
            .expect("online backup accepted");
        assert_eq!(
            started.disposition,
            v1::OfflineMaintenanceStartDisposition::Accepted as i32
        );
        wait_for_barrier_file(&self.hold_dir, BACKUP_HELD).await;
        self
    }

    fn stop(mut self) {
        drop(self.client);
        self.fixture.stop(&mut self.primary);
    }

    /// Releases the backup and waits for its published terminal phase.
    async fn release_and_finish(mut self) {
        release_barrier_file(&self.hold_dir, BACKUP_RELEASE);
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let observed = maintenance_status(&mut self.client, &self.admin, &self.backup)
                .await
                .expect("status answers while the backup finishes")
                .expect("the backup receipt is published");
            if observed.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
                break;
            }
            assert_ne!(
                observed.phase,
                v1::OfflineMaintenancePhase::FailedClosed as i32,
                "the held backup failed"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "the released backup never finished"
            );
            tokio::task::yield_now().await;
        }
        drop(self.client);
        self.fixture.stop(&mut self.primary);
    }
}

// While an online backup holds the maintenance slot inside its artifact
// build, its own status and an earlier migration's status answer from their
// published receipts instead of failing as StorageUnavailable.
// req: MSC-001, MIG-018
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_status_reads_answer_during_an_online_backup() {
    let mut held = HeldBackup::start("status-during-backup", 0x41)
        .await
        .hold_backup()
        .await;
    let backup = maintenance_status(&mut held.client, &held.admin, &held.backup)
        .await
        .expect("GetOfflineMaintenanceOperation answers during the artifact build")
        .expect("the backup receipt is published");
    assert_eq!(backup.operation_id, held.backup);
    assert_eq!(
        backup.phase,
        v1::OfflineMaintenancePhase::Offline as i32,
        "the backup reports its current durable phase"
    );
    for selector in [Some(held.migration), None] {
        let migration = migration_status(&mut held.client, &held.app, selector)
            .await
            .expect("GetContractMigrationOperation answers during the artifact build")
            .expect("the earlier migration is Found");
        assert_eq!(migration.operation_id, held.migration.as_bytes().to_vec());
        assert_eq!(
            migration.phase,
            v1::ContractMigrationPhase::Succeeded as i32
        );
        assert_eq!(
            migration.online_phase,
            v1::OnlineContractMigrationPhase::Complete as i32
        );
    }
    held.release_and_finish().await;
}

// The backup's receipt moves from Accepted through Draining to Offline before
// the artifact build, all while the slot is held. Each status read reports
// the receipt last published, not a phase remembered from the start call.
// req: MSC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_maintenance_observation_reports_the_published_receipt_not_a_cache() {
    let mut held = HeldBackup::start("status-not-a-cache", 0x45)
        .await
        .hold_backup()
        .await;
    for _ in 0..3 {
        let observed = maintenance_status(&mut held.client, &held.admin, &held.backup)
            .await
            .expect("GetOfflineMaintenanceOperation answers while the slot is held")
            .expect("the backup receipt is published");
        assert_eq!(
            observed.phase,
            v1::OfflineMaintenancePhase::Offline as i32,
            "the observation reports the published Offline transition, not the accepted phase"
        );
    }
    held.release_and_finish().await;
}

const START_AWAITING: &str = "reached.StartAwaitingTerminalRelease";

/// Polls `operation` until it reports `Succeeded`. With `route_change`, the
/// refusals of a node replacing its route (an online restore's cutover:
/// `StorageUnavailable` or a details-free transport refusal) are passed over;
/// otherwise, and for any other refusal, a refused read fails the test.
async fn wait_for_succeeded(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: &[u8],
    route_change: bool,
) -> v1::OfflineMaintenanceOperation {
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the operation never reported Succeeded"
        );
        match maintenance_status(client, meta, operation).await {
            Ok(Some(observed)) => {
                assert_ne!(
                    observed.phase,
                    v1::OfflineMaintenancePhase::FailedClosed as i32,
                    "the operation failed closed"
                );
                if observed.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
                    return observed;
                }
            }
            Ok(None) => panic!("a started operation has a published receipt"),
            Err(Some(PublicErrorKind::StorageUnavailable) | None) if route_change => {}
            Err(other) => panic!("status read refused with {other:?}"),
        }
        tokio::task::yield_now().await;
    }
}

fn create_backup(operation: &[u8], name: &str) -> v1::CreateOfflineBackupRequest {
    v1::CreateOfflineBackupRequest {
        request_id: next_request_id(),
        operation_id: operation.to_vec(),
        backup_name: name.into(),
    }
}

fn start_scrub(operation: &[u8]) -> v1::StartOfflineStorageScrubRequest {
    v1::StartOfflineStorageScrubRequest {
        request_id: next_request_id(),
        operation_id: operation.to_vec(),
    }
}

fn restore_backup(operation: &[u8], name: &str) -> v1::RestoreOfflineBackupRequest {
    v1::RestoreOfflineBackupRequest {
        request_id: next_request_id(),
        operation_id: operation.to_vec(),
        backup_name: name.into(),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    }
}

/// The fixture daemon's `terminal_release_wait_ms` when its terminal holds
/// are armed, far above any release, so admission never depends on load.
const FIXTURE_RELEASE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// ADR-0389 Amendment 2 decision 3's bound, generous for a loaded machine:
/// after its terminal receipt, an online task does only its lifecycle
/// transition and releases the slot.
const TERMINAL_TO_RELEASE: std::time::Duration = std::time::Duration::from_secs(1);

/// Drives a start sent while the previous task still holds the slot after
/// renaming its terminal receipt: the start must wait for that task's
/// release instead of failing, and is admitted well before the fixture's long
/// wait could end, so a lost wakeup fails here. The task is released only
/// once the daemon reports the start waiting, so a start that refuses instead
/// completes first and fails here. Any other slot writer, such as the
/// promotion receipt-loss acknowledgement, is driven the same way (ADR-0389
/// Amendment 3).
async fn admitted_after_release<T>(
    hold_dir: &Path,
    release: &str,
    start: impl std::future::Future<Output = Result<T, riffdb_client_rust::ClientError>>,
) -> T {
    let mut start = std::pin::pin!(start);
    tokio::select! {
        result = &mut start => panic!(
            "a slot writer sent after a terminal status returned before the finished task released: {:?}",
            result.err().map(|error| error.public_error().map(|public| public.kind()))
        ),
        () = wait_for_barrier_file(hold_dir, START_AWAITING) => {}
    }
    let marker = hold_dir.join(START_AWAITING);
    // Written before the daemon's wait begins.
    let waiting_since = fs::metadata(&marker)
        .and_then(|metadata| metadata.modified())
        .expect("the waiting marker's time");
    fs::remove_file(&marker).expect("consume the waiting marker");
    release_barrier_file(hold_dir, release);
    let admitted = match start.await {
        Ok(admitted) => admitted,
        Err(error) => panic!(
            "a slot writer after a terminal status was refused: {:?}",
            error.public_error().map(|public| public.kind())
        ),
    };
    let waited = waiting_since
        .elapsed()
        .expect("the marker time is in the past");
    assert!(
        waited < FIXTURE_RELEASE_WAIT / 2,
        "the start was admitted only after {waited:?}, near the wait's bound"
    );
    admitted
}

/// Asserts that the held online task, once its terminal hold returned, did
/// nothing but its lifecycle transition and its release, within
/// [`TERMINAL_TO_RELEASE`] (decision 3).
async fn assert_prompt_release(hold_dir: &Path, task: &str) {
    let name = format!("released.{task}");
    wait_for_barrier_file(hold_dir, &name).await;
    let measured = fs::read_to_string(hold_dir.join(&name)).expect("the release measurement");
    let (elapsed, points) = measured
        .split_once('\n')
        .expect("an elapsed time and the points reached");
    let elapsed = std::time::Duration::from_micros(elapsed.parse().expect("elapsed micros"));
    assert_eq!(
        points, "OnlineTaskReady,OnlineTaskReleased",
        "{task} did more than its lifecycle transition and release"
    );
    assert!(
        elapsed < TERMINAL_TO_RELEASE,
        "{task} held the slot {elapsed:?} after its terminal receipt"
    );
}

/// Asserts a start reusing another operation kind's ID is refused with the
/// stable mismatch, not the retryable refusal.
fn assert_identity_reuse<T: std::fmt::Debug>(
    result: Result<T, riffdb_client_rust::ClientError>,
    what: &str,
) {
    let error = result.expect_err(what);
    assert_eq!(
        error.public_error().map(|public| public.kind()),
        Some(PublicErrorKind::IdempotencyKeyReuse),
        "{what}"
    );
}

// After an online backup, scrub and restore each reports a terminal phase,
// an immediate start of a new operation, maintenance or contract migration,
// is admitted and a repeat of a finished operation is answered from its
// receipt. A start reusing an ID for another kind is the stable mismatch.
// The backup and the scrub are held just after renaming their terminal
// receipt, so the status, the repeat and the new start all land while the
// finished task still holds the maintenance slot (ADR-0389 Amendment 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_after_a_terminal_status_is_admitted() {
    use v1::ContractMigrationStartDisposition as MigrationDisposition;
    use v1::OfflineMaintenanceStartDisposition as Disposition;
    let (_parent, _candidate, artifacts) = gate_a_artifacts();
    let mut held = HeldBackup::start_with("start-after-terminal", 0x51, true).await;
    let hold_dir = held.hold_dir.clone();
    // Only the terminal receipts are held in this test.
    release_barrier_file(&hold_dir, BACKUP_RELEASE);
    let admin = held.admin.clone();
    let backup = next_request_id();
    let scrub = next_request_id();
    let restore = next_request_id();
    let second_backup = next_request_id();
    let backup_name = "terminal-release-backup";

    let started = held
        .client
        .create_offline_backup(create_backup(&backup, backup_name), &admin)
        .await
        .expect("online backup accepted");
    assert_eq!(started.disposition, Disposition::Accepted as i32);
    wait_for_barrier_file(&hold_dir, "reached.OnlineBackupTerminalReceipt").await;
    let finished = wait_for_succeeded(&mut held.client, &admin, &backup, false).await;
    let repeat = held
        .client
        .create_offline_backup(create_backup(&backup, backup_name), &admin)
        .await
        .expect("a repeated backup is answered from its receipt while the task holds the slot");
    assert_eq!(repeat.disposition, Disposition::Terminal as i32);
    assert_eq!(repeat.operation.as_ref(), Some(&finished));
    // A repeat of the finished contract migration is answered from its
    // receipt while the backup still holds the slot.
    let migrated = migration_status(&mut held.client, &held.app, Some(held.migration))
        .await
        .expect("the migration status answers")
        .expect("the migration receipt is published");
    let migration_repeat = held
        .client
        .apply_contract_migration(online_apply(&artifacts, held.migration), &held.app)
        .await
        .expect("a repeated migration is answered from its receipt while the task holds the slot");
    assert_eq!(
        migration_repeat.disposition,
        MigrationDisposition::Terminal as i32
    );
    assert_eq!(migration_repeat.operation.as_ref(), Some(&migrated));
    let mut scrub_client = held.fixture.client("primary").await;
    let scrub_started = admitted_after_release(
        &hold_dir,
        "release.OnlineBackupTerminalReceipt",
        scrub_client.start_offline_storage_scrub(start_scrub(&scrub), &admin),
    )
    .await;
    assert_eq!(scrub_started.disposition, Disposition::Accepted as i32);
    assert_prompt_release(&hold_dir, "OnlineBackupTerminalReceipt").await;

    wait_for_barrier_file(&hold_dir, "reached.OnlineScrubTerminalReceipt").await;
    let finished = wait_for_succeeded(&mut held.client, &admin, &scrub, false).await;
    let repeat = held
        .client
        .start_offline_storage_scrub(start_scrub(&scrub), &admin)
        .await
        .expect("a repeated scrub is answered from its receipt while the task holds the slot");
    assert_eq!(repeat.disposition, Disposition::Terminal as i32);
    assert_eq!(repeat.operation.as_ref(), Some(&finished));
    let migration_repeat = held
        .client
        .apply_contract_migration(online_apply(&artifacts, held.migration), &held.app)
        .await
        .expect("a repeated migration is answered from its receipt while the scrub holds the slot");
    assert_eq!(
        migration_repeat.disposition,
        MigrationDisposition::Terminal as i32
    );
    assert_eq!(migration_repeat.operation.as_ref(), Some(&migrated));
    // Reusing the finished scrub's operation ID for another kind is the
    // stable mismatch, answered from the receipt without waiting.
    assert_identity_reuse(
        held.client
            .create_offline_backup(create_backup(&scrub, "reused-identity"), &admin)
            .await,
        "a backup reusing the scrub's operation ID",
    );
    assert_identity_reuse(
        held.client
            .retire_offline_backup(
                v1::RetireOfflineBackupRequest {
                    request_id: next_request_id(),
                    operation_id: scrub.clone(),
                    backup_name: backup_name.into(),
                },
                &admin,
            )
            .await,
        "a retire reusing the scrub's operation ID",
    );
    // A new contract migration start waits for the finished scrub's release.
    // It names the parent already migrated, so it resolves as applied.
    let mut migration_client = held.fixture.client("primary").await;
    let migration_started = admitted_after_release(
        &hold_dir,
        "release.OnlineScrubTerminalReceipt",
        migration_client
            .apply_contract_migration(online_apply(&artifacts, operation_id(0x53)), &held.app),
    )
    .await;
    assert_prompt_release(&hold_dir, "OnlineScrubTerminalReceipt").await;
    assert_eq!(
        migration_started.disposition,
        MigrationDisposition::AlreadyApplied as i32
    );
    drop(migration_client);
    let mut restore_client = held.fixture.client("primary").await;
    let restore_started = restore_client
        .restore_offline_backup(restore_backup(&restore, backup_name), &admin)
        .await
        .expect("a restore after a migration start is admitted");
    assert_eq!(restore_started.disposition, Disposition::Accepted as i32);

    let finished = wait_for_succeeded(&mut restore_client, &admin, &restore, true).await;
    let repeat = restore_client
        .restore_offline_backup(restore_backup(&restore, backup_name), &admin)
        .await
        .expect("a repeated restore is answered from its receipt");
    assert_eq!(repeat.disposition, Disposition::Terminal as i32);
    assert_eq!(repeat.operation.as_ref(), Some(&finished));
    let next = restore_client
        .create_offline_backup(
            create_backup(&second_backup, "after-restore-backup"),
            &admin,
        )
        .await
        .expect("a start after a restore reports Succeeded is admitted");
    assert_eq!(next.disposition, Disposition::Accepted as i32);
    wait_for_succeeded(&mut restore_client, &admin, &second_backup, false).await;
    drop(scrub_client);
    drop(restore_client);
    held.stop();
}

// ADR-0389 Amendment 3: every administrative slot writer, not only a start,
// is admitted after a terminal status. AcknowledgePromotionReceiptLoss sent
// as soon as an online backup reports Succeeded, while the backup is held just
// after renaming its terminal receipt and so still holds the maintenance slot,
// waits for the finished task's release and answers on its first attempt
// instead of failing with StorageUnavailable. On a store that never retired a
// promotion the answer is no_retired_promotion.
// req: PRT-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledgement_after_a_terminal_backup_status_is_admitted() {
    let mut held = HeldBackup::start_with("acknowledgement-after-terminal", 0x61, true).await;
    let hold_dir = held.hold_dir.clone();
    // Only the terminal receipt is held in this test.
    release_barrier_file(&hold_dir, BACKUP_RELEASE);
    let admin = held.admin.clone();
    let backup = next_request_id();
    let started = held
        .client
        .create_offline_backup(create_backup(&backup, "acknowledgement-backup"), &admin)
        .await
        .expect("online backup accepted");
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&hold_dir, "reached.OnlineBackupTerminalReceipt").await;
    wait_for_succeeded(&mut held.client, &admin, &backup, false).await;
    let mut acknowledging = held.fixture.client("primary").await;
    let acknowledged = admitted_after_release(
        &hold_dir,
        "release.OnlineBackupTerminalReceipt",
        acknowledging.acknowledge_promotion_receipt_loss(
            v1::AcknowledgePromotionReceiptLossRequest {
                request_id: next_request_id(),
            },
            &admin,
        ),
    )
    .await;
    assert_eq!(
        acknowledged.outcome,
        v1::PromotionReceiptLossAcknowledgement::NoRetiredPromotion as i32
    );
    assert_prompt_release(&hold_dir, "OnlineBackupTerminalReceipt").await;
    drop(acknowledging);
    held.stop();
}

// A latest-migration status poll is a read. It must never remove the
// temporary file a receipt writer is building beside a published receipt.
// req: MIG-024
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_latest_migration_status_poll_never_removes_an_unpublished_receipt() {
    let mut held = HeldBackup::start("status-poll-keeps-temp", 0x49).await;
    let temporary = held
        .fixture
        .backups("primary")
        .join(".maintenance")
        .join("online_migrations")
        .join(held.migration.to_string())
        .join(".online-receipt-v1.tmp");
    write_protected(&temporary, b"a receipt replacement being written");
    let latest = migration_status(&mut held.client, &held.app, None)
        .await
        .expect("the latest selector answers")
        .expect("the latest migration is Found");
    assert_eq!(latest.operation_id, held.migration.as_bytes().to_vec());
    assert!(
        temporary.exists(),
        "a status poll removed the file a receipt writer is building"
    );
    fs::remove_file(&temporary).expect("remove the planted temporary");
    held.stop();
}

// Status reads polled while an online migration's receipt changes phase each
// return one whole published receipt, and no read reports an earlier phase
// than a read that completed before it started.
// req: MSC-004, MIG-018
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_status_reads_never_go_backward_across_phase_transitions() {
    let fixture = ClusterFixture::new("status-never-backward");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let (parent, candidate, artifacts) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x4d,
    )
    .await;
    // More rows than one backfill batch holds, so the receipt moves through
    // several published transitions.
    for id in 1..=300_u64 {
        exec_save_row(&mut client, &app, Some(1), id, id as i64).await;
    }
    let migration = operation_id(0x4e);
    // Polling starts before Apply, so it also races the first publication.
    let pollers = start_never_backward_pollers(&fixture, "primary", &app, migration).await;
    let accepted = client
        .apply_contract_migration(online_apply(&artifacts, migration), &app)
        .await
        .expect("online migration accepted");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    let terminal = finish_never_backward_pollers(pollers).await;
    assert!(
        terminal.checked_rows >= 300,
        "the backfill checked every row"
    );
    drop(client);
    fixture.stop(&mut primary);
}

// While a promotion holds the slot inside its cutover, the node's routes are
// not yet the promoted ones, so a migration status call answers at once with
// the retryable StorageUnavailable: it never waits for custody, the slot or the
// receipt lock (the cutover is held until after it answers). Once the promoted
// route is installed, the same call finds the migration this node completed
// as primary before it was switched over and back.
// req: MSC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_status_reads_answer_during_the_promotion_cutover() {
    let fixture = ClusterFixture::new("status-during-promotion");
    let hold_dir = fixture.root.path().join("status-holds");
    let cutover_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&hold_dir).expect("create hold dir");
    fs::create_dir_all(&cutover_dir).expect("create cutover dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin) = fixture.seed_primary_bootstrap();
    let hold = hold_dir.to_str().expect("hold dir path").to_owned();
    // Node A: the primary, later switched over to B and then promoted back.
    let mut a = fixture.start_cutover_fixture(
        &cutover_dir,
        &[("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR", hold.as_str())],
    );
    let mut control = fixture.client("primary").await;
    deploy_contract_source(&mut control, &admin, GATE_A_V1).await;
    let replication = fixture
        .create_replication_capability(&mut control, &admin)
        .await;
    let fence = super::promotion_mid_backfill::create_fence_capability(&mut control, &admin).await;
    let (parent, candidate, artifacts) = gate_a_artifacts();
    let app = create_union_capability(
        &mut control,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x51,
    )
    .await;
    for id in 1..=20_u64 {
        exec_save_row(&mut control, &app, Some(1), id, id as i64).await;
    }
    let first = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let generation = register_on(&mut control, &admin, first.clone()).await;
    fixture.configure_follower(lineage, &replication);
    let mut b = fixture.start("follower", Some("follower"));

    // A completes a migration as primary, and B applies its cutover.
    let migration = operation_id(0x52);
    let accepted = control
        .apply_contract_migration(online_apply(&artifacts, migration), &app)
        .await
        .expect("online migration accepted");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    wait_for_migration_terminal(&mut control, &app, migration).await;
    drop(control);
    let mut follower = fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    wait_for_follower_contract_version(&mut follower, &app, 2, deadline, "switchover").await;
    drop(follower);

    // Switch over A to B: A is demoted in place and attached to B.
    let (receipt, second) = switchover(
        &fixture,
        ("primary", "follower"),
        &admin,
        &fence,
        first,
        generation,
        2,
    )
    .await;
    let second_generation = register_on(
        &mut fixture.client("follower").await,
        &admin,
        second.clone(),
    )
    .await;
    attach(&fixture, "primary", "follower", &fence, &receipt, &second).await;

    // Switch back: demote B, then promote A, which holds inside its cutover.
    let fence_operation = demote(&fixture, "follower", &fence, &second, second_generation)
        .await
        .fence_operation_id;
    let mut promoting = fixture.client("primary").await;
    let promotion_admin = admin.clone();
    let promotion = tokio::spawn(async move {
        promoting
            .promote_follower(
                v1::PromoteFollowerRequest {
                    request_id: next_request_id(),
                    operation_id: next_request_id(),
                    fence_operation_id: fence_operation,
                    target: Some(second),
                    registration_generation: second_generation,
                    lossless_switchover: true,
                    accept_cutover_loss_operation_id: Vec::new(),
                },
                &promotion_admin,
            )
            .await
            .map(|response| response.receipt.expect("promotion receipt"))
    });
    wait_for_barrier_file(&hold_dir, PROMOTION_HELD).await;
    let mut status = fixture.client("primary").await;
    // The cutover stays held until this call has answered, so an answer at
    // all proves it waited for neither custody, the slot nor the receipt lock.
    let during = tokio::time::timeout(
        RPC_TIMEOUT,
        migration_status(&mut status, &app, Some(migration)),
    )
    .await
    .expect("the status call answers while the cutover is held");
    assert_eq!(
        during,
        Err(Some(PublicErrorKind::StorageUnavailable)),
        "during the cutover the node answers with the retryable StorageUnavailable"
    );
    assert!(
        !hold_dir.join(PROMOTION_RELEASE).exists(),
        "the answer came while the cutover was still held"
    );
    release_barrier_file(&hold_dir, PROMOTION_RELEASE);
    promotion
        .await
        .expect("promotion task")
        .expect("A is promoted once its cutover is released");
    let after = migration_status(&mut status, &app, Some(migration))
        .await
        .expect("the promoted node answers")
        .expect("the migration completed before the promotion is Found");
    assert_eq!(after.operation_id, migration.as_bytes().to_vec());
    assert_eq!(after.phase, v1::ContractMigrationPhase::Succeeded as i32);
    drop(status);
    fixture.stop(&mut a);
    fixture.stop(&mut b);
}

async fn register_on(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    target: v1::ReplicationFollowerTarget,
) -> u64 {
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(target),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            admin,
        )
        .await
        .expect("register follower")
        .result
    else {
        panic!("follower registration receipt");
    };
    registered.registration_generation
}

/// Phase 1 of a switchover: drains and demotes `from` to a fenced standby and
/// returns the request, whose fence operation the promotion names.
async fn demote(
    fixture: &ClusterFixture,
    from: &str,
    fence: &CallMetadata,
    target: &v1::ReplicationFollowerTarget,
    generation: u64,
) -> v1::DemotePrimaryToFollowerRequest {
    let prepare = v1::DemotePrimaryToFollowerRequest {
        request_id: next_request_id(),
        fence_operation_id: next_request_id(),
        target: Some(target.clone()),
        registration_generation: generation,
        ..Default::default()
    };
    let Some(v1::demote_primary_to_follower_response::Result::Receipt(handoff)) = fixture
        .client(from)
        .await
        .demote_primary_to_follower(prepare.clone(), fence)
        .await
        .expect("demote the primary")
        .result
    else {
        panic!("demotion handoff receipt");
    };
    assert!(!handoff.attached_as_follower);
    prepare
}

/// Demotes `from` and losslessly promotes `to`, returning the demotion
/// request, the promotion receipt and the target `from` re-attaches under,
/// with hold `hold`.
async fn switchover(
    fixture: &ClusterFixture,
    (from, to): (&str, &str),
    admin: &CallMetadata,
    fence: &CallMetadata,
    current: v1::ReplicationFollowerTarget,
    generation: u64,
    hold: u8,
) -> (
    (
        v1::DemotePrimaryToFollowerRequest,
        v1::FollowerPromotionReceipt,
    ),
    v1::ReplicationFollowerTarget,
) {
    let prepare = demote(fixture, from, fence, &current, generation).await;
    let receipt = fixture
        .client(to)
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: prepare.fence_operation_id.clone(),
                target: Some(current.clone()),
                registration_generation: generation,
                lossless_switchover: true,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            admin,
        )
        .await
        .expect("lossless promotion")
        .receipt
        .expect("promotion receipt");
    let reattached = v1::ReplicationFollowerTarget {
        leadership_epoch: receipt.leadership_epoch,
        hold_id: vec![hold; 16],
        ..current
    };
    ((prepare, receipt), reattached)
}

/// Phase 2 of a switchover: attaches the demoted `from` to `to` at the
/// handoff anchor of `receipt`, under the hold of `target`.
async fn attach(
    fixture: &ClusterFixture,
    from: &str,
    to: &str,
    fence: &CallMetadata,
    (prepare, receipt): &(
        v1::DemotePrimaryToFollowerRequest,
        v1::FollowerPromotionReceipt,
    ),
    target: &v1::ReplicationFollowerTarget,
) {
    let root = fixture.root.path();
    let Some(v1::demote_primary_to_follower_response::Result::Receipt(attached)) = fixture
        .client(from)
        .await
        .demote_primary_to_follower(
            v1::DemotePrimaryToFollowerRequest {
                request_id: next_request_id(),
                new_source_endpoint: fixture.endpoint(to),
                new_source_server_name: "127.0.0.1".into(),
                new_follower_hold_id: target.hold_id.clone(),
                new_leadership_epoch: receipt.leadership_epoch,
                handoff_promotion_receipt: receipt.handoff_promotion_receipt.clone(),
                new_source_trust_root_path: root.join("ca.crt").display().to_string(),
                new_source_credential_path: root.join("replication.token").display().to_string(),
                ..prepare.clone()
            },
            fence,
        )
        .await
        .expect("attach the demoted primary")
        .result
    else {
        panic!("demotion attachment receipt");
    };
    assert!(attached.attached_as_follower);
}

const DEMOTION_WAITING_FOR_CUSTODY: &str = "reached.DemotionWaitingForCustody";

// While a real daemon's online backup is held inside its artifact build,
// Pause, Resume and Abort of an earlier migration return what they return for
// its terminal state, and Abort of an absent/unknown operation returns
// not_found (or authorization_denied for an unknown exact ID, matching idle);
// none returns StorageUnavailable or Busy.
// req: MSC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controls_during_an_online_backup_return_terminal_or_not_found_never_unavailable() {
    let mut held = HeldBackup::start("controls-during-backup", 0x61).await;

    // Baseline while idle: Pause, Resume, and Abort of the completed migration
    // each return Found(Complete/Succeeded), and Abort of an unknown exact ID
    // returns AuthorizationDenied (no receipt lineage to authorize against).
    let idle_pause = held
        .client
        .pause_contract_migration(
            v1::PauseContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        )
        .await
        .expect("idle Pause of completed migration");
    let idle_resume = held
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        )
        .await
        .expect("idle Resume of completed migration");
    let idle_abort = held
        .client
        .abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        )
        .await
        .expect("idle Abort of completed migration");
    let unknown_id = operation_id(0x6F).as_bytes().to_vec();
    let idle_unknown_abort = held
        .client
        .abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: unknown_id.clone(),
            },
            &held.app,
        )
        .await
        .expect_err("idle Abort of unknown exact ID returns AuthorizationDenied")
        .public_error()
        .map(|error| error.kind());
    assert_eq!(
        idle_unknown_abort,
        Some(PublicErrorKind::AuthorizationDenied)
    );

    // Now hold an online backup inside its artifact build and repeat every control.
    let mut held = held.hold_backup().await;

    let during_pause = tokio::time::timeout(
        RPC_TIMEOUT,
        held.client.pause_contract_migration(
            v1::PauseContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        ),
    )
    .await
    .expect("Pause answers during held online backup")
    .expect("Pause must not return StorageUnavailable during online backup");
    assert_eq!(during_pause.result, idle_pause.result);
    assert!(matches!(
        during_pause.result,
        Some(v1::pause_contract_migration_response::Result::Found(ref op))
            if op.phase == v1::ContractMigrationPhase::Succeeded as i32
                && op.online_phase == v1::OnlineContractMigrationPhase::Complete as i32
    ));

    let during_resume = tokio::time::timeout(
        RPC_TIMEOUT,
        held.client.resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        ),
    )
    .await
    .expect("Resume answers during held online backup")
    .expect("Resume must not return StorageUnavailable during online backup");
    assert_eq!(during_resume.result, idle_resume.result);
    assert!(matches!(
        during_resume.result,
        Some(v1::resume_contract_migration_response::Result::Found(ref op))
            if op.phase == v1::ContractMigrationPhase::Succeeded as i32
                && op.online_phase == v1::OnlineContractMigrationPhase::Complete as i32
    ));

    let during_abort = tokio::time::timeout(
        RPC_TIMEOUT,
        held.client.abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: held.migration.as_bytes().to_vec(),
            },
            &held.app,
        ),
    )
    .await
    .expect("Abort answers during held online backup")
    .expect("Abort must not return StorageUnavailable during online backup");
    assert_eq!(during_abort.result, idle_abort.result);
    assert!(matches!(
        during_abort.result,
        Some(v1::abort_contract_migration_response::Result::Found(ref op))
            if op.phase == v1::ContractMigrationPhase::Succeeded as i32
                && op.online_phase == v1::OnlineContractMigrationPhase::Complete as i32
    ));

    let during_unknown_abort = tokio::time::timeout(
        RPC_TIMEOUT,
        held.client.abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: unknown_id,
            },
            &held.app,
        ),
    )
    .await
    .expect("Abort of unknown exact ID answers during held online backup")
    .expect_err("Abort of unknown exact ID matches idle authorization refusal")
    .public_error()
    .map(|error| error.kind());
    assert_eq!(during_unknown_abort, idle_unknown_abort);

    held.release_and_finish().await;

    // On a database with no prior migration, Abort with an absent selector
    // returns NotFound while an online backup is held inside its artifact build.
    let fixture = ClusterFixture::new("controls-not-found-during-backup");
    let hold_dir = fixture.root.path().join("status-holds");
    let cutover_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&hold_dir).expect("create hold dir");
    fs::create_dir_all(&cutover_dir).expect("create cutover dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin) = fixture.seed_primary_bootstrap();
    let hold = hold_dir.to_str().expect("hold dir path").to_owned();
    let mut primary = fixture.start_cutover_fixture(
        &cutover_dir,
        &[("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR", hold.as_str())],
    );
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let (parent, candidate, _) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x62,
    )
    .await;
    let backup_op = next_request_id();
    let started = client
        .create_offline_backup(create_backup(&backup_op, "not-found-held-backup"), &admin)
        .await
        .expect("online backup accepted");
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&hold_dir, BACKUP_HELD).await;

    let not_found_abort = tokio::time::timeout(
        RPC_TIMEOUT,
        client.abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: Vec::new(),
            },
            &app,
        ),
    )
    .await
    .expect("Abort of absent operation answers during held online backup")
    .expect("Abort must return NotFound, never StorageUnavailable");
    assert!(
        matches!(
            not_found_abort.result,
            Some(v1::abort_contract_migration_response::Result::NotFound(_))
        ),
        "expected NotFound during held backup, got {not_found_abort:?}"
    );

    release_barrier_file(&hold_dir, BACKUP_RELEASE);
    wait_for_succeeded(&mut client, &admin, &backup_op, false).await;
    drop(client);
    fixture.stop(&mut primary);
}

// While an online backup is held inside its artifact build, CreateOfflineBackup,
// StartOfflineStorageScrub, and ApplyContractMigration under new operation IDs
// each return BUSY naming holder ONLINE_BACKUP and the backup's operation ID,
// and a repeat of the backup's own start returns ALREADY_ACCEPTED.
// req: MSC-007
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflicting_starts_during_an_online_backup_return_busy_naming_the_backup() {
    let fixture = ClusterFixture::new("starts-busy-during-backup");
    let hold_dir = fixture.root.path().join("status-holds");
    let cutover_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&hold_dir).expect("create hold dir");
    fs::create_dir_all(&cutover_dir).expect("create cutover dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin) = fixture.seed_primary_bootstrap();
    let hold = hold_dir.to_str().expect("hold dir path").to_owned();
    let mut primary = fixture.start_cutover_fixture(
        &cutover_dir,
        &[("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR", hold.as_str())],
    );
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let (parent, candidate, artifacts) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x71,
    )
    .await;
    for id in 1..=5_u64 {
        exec_save_row(&mut client, &app, Some(1), id, id as i64).await;
    }

    let backup_op = next_request_id();
    let started = client
        .create_offline_backup(create_backup(&backup_op, "busy-held-backup"), &admin)
        .await
        .expect("online backup accepted");
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&hold_dir, BACKUP_HELD).await;

    // 1. Conflicting CreateOfflineBackup under a new operation ID -> BUSY.
    let second_backup = tokio::time::timeout(
        RPC_TIMEOUT,
        client.create_offline_backup(
            create_backup(&next_request_id(), "conflicting-backup"),
            &admin,
        ),
    )
    .await
    .expect("conflicting CreateOfflineBackup answers without waiting")
    .expect("conflicting CreateOfflineBackup returns typed BUSY, not StorageUnavailable");
    assert_eq!(
        second_backup.disposition,
        v1::OfflineMaintenanceStartDisposition::Busy as i32
    );
    assert!(second_backup.operation.is_none(), "{second_backup:?}");
    let busy = second_backup.busy.expect("MaintenanceBusy payload");
    assert_eq!(busy.holder, v1::MaintenanceHolderKind::OnlineBackup as i32);
    assert_eq!(busy.holder_operation_id, backup_op);

    // 2. Conflicting StartOfflineStorageScrub under a new operation ID -> BUSY.
    let scrub = tokio::time::timeout(
        RPC_TIMEOUT,
        client.start_offline_storage_scrub(start_scrub(&next_request_id()), &admin),
    )
    .await
    .expect("conflicting StartOfflineStorageScrub answers without waiting")
    .expect("conflicting StartOfflineStorageScrub returns typed BUSY, not StorageUnavailable");
    assert_eq!(
        scrub.disposition,
        v1::OfflineMaintenanceStartDisposition::Busy as i32
    );
    assert!(scrub.operation.is_none(), "{scrub:?}");
    let busy = scrub.busy.expect("MaintenanceBusy payload");
    assert_eq!(busy.holder, v1::MaintenanceHolderKind::OnlineBackup as i32);
    assert_eq!(busy.holder_operation_id, backup_op);

    // 3. Conflicting ApplyContractMigration under a new operation ID -> BUSY.
    let mig_op = operation_id(0x72);
    let migration = tokio::time::timeout(
        RPC_TIMEOUT,
        client.apply_contract_migration(online_apply(&artifacts, mig_op), &app),
    )
    .await
    .expect("conflicting ApplyContractMigration answers without waiting")
    .expect("conflicting ApplyContractMigration returns typed BUSY, not StorageUnavailable");
    assert_eq!(
        migration.disposition,
        v1::ContractMigrationStartDisposition::Busy as i32
    );
    assert!(migration.operation.is_none(), "{migration:?}");
    let busy = migration.busy.expect("MaintenanceBusy payload");
    assert_eq!(busy.holder, v1::MaintenanceHolderKind::OnlineBackup as i32);
    assert_eq!(busy.holder_operation_id, backup_op);

    // 4. Repeat of the backup's own start -> ALREADY_ACCEPTED (never BUSY).
    let repeat = tokio::time::timeout(
        RPC_TIMEOUT,
        client.create_offline_backup(create_backup(&backup_op, "busy-held-backup"), &admin),
    )
    .await
    .expect("repeat of held backup answers without waiting")
    .expect("repeat of held backup returns ALREADY_ACCEPTED");
    assert_eq!(
        repeat.disposition,
        v1::OfflineMaintenanceStartDisposition::AlreadyAccepted as i32
    );
    assert!(repeat.busy.is_none(), "{repeat:?}");
    let op = repeat.operation.expect("repeat carries operation");
    assert_eq!(op.operation_id, backup_op);

    release_barrier_file(&hold_dir, BACKUP_RELEASE);
    wait_for_succeeded(&mut client, &admin, &backup_op, false).await;
    drop(client);
    fixture.stop(&mut primary);
}

// On a real primary whose online backup is held inside its artifact build, a
// switchover's demotion is not applied until the backup's receipt is terminal;
// the published backup manifest names the pre-demotion lineage and frontier,
// and the demotion then completes.
// req: MSC-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demotion_waits_for_an_online_backup_artifact_and_never_interleaves() {
    let fixture = ClusterFixture::new("demotion-waits-for-backup");
    let hold_dir = fixture.root.path().join("status-holds");
    let cutover_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&hold_dir).expect("create hold dir");
    fs::create_dir_all(&cutover_dir).expect("create cutover dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin) = fixture.seed_primary_bootstrap();
    let hold = hold_dir.to_str().expect("hold dir path").to_owned();
    let mut a = fixture.start_cutover_fixture(
        &cutover_dir,
        &[("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR", hold.as_str())],
    );
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let replication = fixture
        .create_replication_capability(&mut client, &admin)
        .await;
    let fence = super::promotion_mid_backfill::create_fence_capability(&mut client, &admin).await;
    let (parent, candidate, _) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x81,
    )
    .await;
    for id in 1..=20_u64 {
        exec_save_row(&mut client, &app, Some(1), id, id as i64).await;
    }
    let first = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let generation = register_on(&mut client, &admin, first.clone()).await;
    fixture.configure_follower(lineage, &replication);
    let mut b = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app, 1, 20, &[2]).await;
    drop(follower_client);

    // Start an online backup on primary A and hold it inside OnlineBackupArtifactBuild.
    let backup_op = next_request_id();
    let backup_name = "backup-before-demotion";
    let started = client
        .create_offline_backup(create_backup(&backup_op, backup_name), &admin)
        .await
        .expect("online backup accepted");
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&hold_dir, BACKUP_HELD).await;

    // Issue Phase 1 demotion (PrepareHandoff) concurrently while the backup is held.
    let prepare_request = v1::DemotePrimaryToFollowerRequest {
        request_id: next_request_id(),
        fence_operation_id: next_request_id(),
        target: Some(first.clone()),
        registration_generation: generation,
        ..Default::default()
    };
    let demote_task = {
        let mut demote_client = fixture.client("primary").await;
        let fence = fence.clone();
        let req = prepare_request.clone();
        tokio::spawn(async move { demote_client.demote_primary_to_follower(req, &fence).await })
    };

    // Wait deterministically until demotion reaches the custody wait.
    wait_for_barrier_file(&hold_dir, DEMOTION_WAITING_FOR_CUSTODY).await;

    // While the backup is still held:
    // 1. Demotion must not have finished or fenced the primary.
    assert!(
        !demote_task.is_finished(),
        "demotion must wait for online backup custody instead of interleaving"
    );
    // 2. The backup receipt is still non-terminal (Offline).
    let during_backup = maintenance_status(&mut client, &admin, &backup_op)
        .await
        .expect("backup status answers while demotion waits")
        .expect("backup receipt present");
    assert_eq!(
        during_backup.phase,
        v1::OfflineMaintenancePhase::Offline as i32,
        "backup must still be non-terminal before release"
    );
    // 3. Primary writes still succeed (PrimaryFence has not run yet).
    exec_save_row(&mut client, &app, Some(1), 21, 21).await;

    // Release the backup; it builds its MVCC snapshot on the pre-demotion
    // lineage, publishes its terminal receipt, and releases custody so the
    // waiting demotion proceeds.
    release_barrier_file(&hold_dir, BACKUP_RELEASE);
    let handoff = match tokio::time::timeout(STARTUP_TIMEOUT, demote_task)
        .await
        .expect("demotion completes after backup releases custody")
        .expect("demotion task joined")
        .expect("demotion Phase 1 succeeds")
        .result
    {
        Some(v1::demote_primary_to_follower_response::Result::Receipt(receipt)) => receipt,
        other => panic!("expected demotion handoff receipt, got {other:?}"),
    };
    assert!(!handoff.attached_as_follower);

    // The backup receipt must already be terminal Succeeded once demotion ran.
    let completed_backup = maintenance_status(&mut client, &admin, &backup_op)
        .await
        .expect("backup status after demotion")
        .expect("backup receipt present");
    assert_eq!(
        completed_backup.phase,
        v1::OfflineMaintenancePhase::Succeeded as i32
    );

    // Complete the switchover: promote B to epoch 2 and attach A as follower.
    let promoted = fixture
        .client("follower")
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: prepare_request.fence_operation_id.clone(),
                target: Some(first.clone()),
                registration_generation: generation,
                lossless_switchover: true,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("lossless promotion of B")
        .receipt
        .expect("promotion receipt");
    assert_eq!(
        promoted.leadership_epoch,
        lineage.leadership_epoch().get() + 1
    );
    let reattached = v1::ReplicationFollowerTarget {
        leadership_epoch: promoted.leadership_epoch,
        hold_id: vec![2; 16],
        ..first
    };
    let _ = register_on(
        &mut fixture.client("follower").await,
        &admin,
        reattached.clone(),
    )
    .await;
    attach(
        &fixture,
        "primary",
        "follower",
        &fence,
        &(prepare_request, promoted),
        &reattached,
    )
    .await;

    drop(client);
    fixture.stop(&mut a);
    fixture.stop(&mut b);

    // Verify the published backup manifest names the pre-demotion lineage and
    // frontier (and does not contain the post-demotion lineage or PrimaryFence).
    let (maint, _) =
        RedbMaintenanceStorage::open(fixture.database("primary"), fixture.backups("primary"))
            .expect("open maintenance storage on demoted node");
    let backup_name_v1 = BackupNameV1::new(backup_name).expect("backup name");
    let stage = maint
        .stage_recovery_restore_candidate(
            riffdb_types::OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(
                9, [0x89; 10],
            )
            .expect("stage op id"),
            &backup_name_v1,
            startup_inputs(),
        )
        .expect("stage and verify published backup manifest");
    let manifest = stage.manifest();
    assert_eq!(manifest.database_id(), lineage.database_id());
    assert_eq!(
        manifest.history_incarnation(),
        Some(lineage.history_incarnation())
    );
    assert_eq!(
        manifest.last_commit_sequence(),
        riffdb_types::CommitSequence::new(21),
        "backup manifest must name the exact pre-demotion application frontier"
    );
    let backup_ports = open_primary_ports(stage.staged_database_file());
    let backup_history = backup_ports
        .read_current_history_state_v3()
        .expect("read backup changelog history state");
    drop(backup_ports);
    stage.discard().expect("discard verified stage");

    assert_eq!(
        backup_history.lineage(),
        lineage,
        "published backup must belong to the pre-demotion lineage (epoch 1)"
    );
    let handoff_seq = handoff
        .handoff_position
        .as_ref()
        .expect("handoff position")
        .transaction_sequence;
    assert!(
        backup_history.tail().sequence().get() < handoff_seq,
        "published backup tail ({}) must precede the demotion PrimaryFence ({handoff_seq})",
        backup_history.tail().sequence().get()
    );
}

// On a real primary+follower pair, materializing a follower's parallel online
// contract migration stage snapshot must not stall replication frame applies
// and acknowledgements while the snapshot copy is in flight, and the live
// writes applied during the snapshot must be preserved across the v2 cutover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_follower_migration_snapshot_does_not_stall_replication_applies() {
    let fixture = ClusterFixture::new("follower-mig-snapshot-nonblocking");
    let hold_dir = fixture.root.path().join("follower-snapshot-hold");
    fs::create_dir_all(&hold_dir).expect("create hold dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let replication = fixture
        .create_replication_capability(&mut client, &admin)
        .await;
    let (parent, candidate, artifacts) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x82,
    )
    .await;
    for id in 1..=10_u64 {
        exec_save_row(&mut client, &app, Some(1), id, id as i64).await;
    }

    fixture.configure_follower(lineage, &replication);
    let hold_str = hold_dir.to_str().expect("hold dir str").to_owned();
    let follower_spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-online-cutover-fixture"))
        .expect("cutover fixture bin")
        .clear_environment()
        .arg("--config")
        .expect("arg")
        .arg(fixture.config("follower"))
        .expect("config arg")
        .arg("--mode")
        .expect("mode arg")
        .arg("follower")
        .expect("follower arg")
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .expect("failure evidence env")
        .env("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR", &hold_str)
        .expect("hold dir env")
        .env("RIFFDB_FOLLOWER_HOLD_SNAPSHOT", "1")
        .expect("hold snapshot env");
    let mut follower = ChildProcessController::spawn(&follower_spec).expect("spawn follower");
    let ready = follower
        .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .expect("follower ready");
    assert!(ready.starts_with("riffdbd-ready-v1\t"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app, 1, 10, &[2]).await;

    // Trigger online contract migration v1 -> v2 on primary.
    let operation =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(9_001, [0x77; 10])
            .expect("migration op id");
    let applied = client
        .apply_contract_migration(online_apply(&artifacts, operation), &app)
        .await
        .expect("apply online migration");
    assert_eq!(
        applied.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Wait until the follower enters snapshot materialization and pauses at the barrier.
    wait_for_barrier_file(&hold_dir, "reached.FollowerSnapshotMaterialize").await;

    // While the follower's migration snapshot is STILL in flight (held at the
    // barrier), issue a new live write on the primary and prove the follower
    // applies it promptly without being stalled by the snapshot copy.
    exec_save_row(&mut client, &app, Some(1), 999, 999).await;
    let applied_while_snapshotting = tokio::time::timeout(
        Duration::from_secs(5),
        wait_until_entity_present(&mut follower_client, &app, 1, 999, &[2]),
    )
    .await;
    release_barrier_file(&hold_dir, "release.FollowerSnapshotMaterialize");
    applied_while_snapshotting.expect(
        "follower must keep applying and acknowledging live replication frames while its online migration snapshot materializes",
    );

    // Wait for the online migration to reach Complete on primary and v2 on follower,
    // verifying the live write applied during snapshotting survived cutover.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let state = migration_status(&mut client, &app, Some(operation))
            .await
            .expect("migration status")
            .expect("migration receipt");
        if state.online_phase == v1::OnlineContractMigrationPhase::Complete as i32 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "online migration did not complete: phase={}",
            state.online_phase
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Wait for follower to reach v2 active contract and confirm row 999 survived cutover.
    let follower_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(resp) = follower_client
            .get_active_contract(
                v1::GetActiveContractRequest {
                    request_id: next_request_id(),
                },
                &admin,
            )
            .await
            && matches!(
                resp.result,
                Some(v1::get_active_contract_response::Result::Present(ref desc))
                    if desc.contract_version == 2
            )
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < follower_deadline,
            "follower did not cut over to contract version 2"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    wait_until_entity_present(&mut follower_client, &app, 1, 999, &[2]).await;

    drop(follower_client);
    drop(client);
    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
}

// On a real primary with production-default durability, retiring a named backup
// must run online without closing ordinary application admission or returning
// `StorageUnavailable` (`RDB-STORAGE-0101`) to concurrent reads and writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_backup_retire_serves_live_application_traffic_without_storage_unavailable() {
    let fixture = ClusterFixture::new("online-backup-retire-live-traffic");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let (parent, candidate, _) = gate_a_artifacts();
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &parent,
        &candidate,
        0x83,
    )
    .await;
    for id in 1..=20_u64 {
        exec_save_row(&mut client, &app, Some(1), id, id as i64).await;
    }

    // Create a named backup online and wait for it to succeed.
    let create_op = next_request_id();
    let backup_name = "retire-online-live-traffic";
    let created = client
        .create_offline_backup(create_backup(&create_op, backup_name), &admin)
        .await
        .expect("create backup");
    assert_eq!(
        created.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let st = maintenance_status(&mut client, &admin, &create_op)
            .await
            .expect("create status")
            .expect("create receipt");
        if st.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "create timed out");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let backup_dir = fixture.backups("primary").join(backup_name);
    assert!(
        backup_dir.is_dir(),
        "backup directory must exist before retirement"
    );

    // Start backup retirement and immediately issue live application commands
    // until retirement reaches Succeeded; none may fail with StorageUnavailable.
    let retire_op = next_request_id();
    let retired = client
        .retire_offline_backup(
            v1::RetireOfflineBackupRequest {
                request_id: next_request_id(),
                operation_id: retire_op.clone(),
                backup_name: backup_name.to_owned(),
            },
            &admin,
        )
        .await
        .expect("retire backup accepted");
    assert!(
        retired.disposition == v1::OfflineMaintenanceStartDisposition::Accepted as i32
            || retired.disposition == v1::OfflineMaintenanceStartDisposition::Terminal as i32
    );

    let mut next_id = 100_u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        // Issue a live application write on every poll iteration; unpatched
        // offline retirement immediately rejects this with StorageUnavailable.
        let mut fields = vec![
            v1::ValueField {
                name: "id".to_owned(),
                field_id: None,
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::U64Value(next_id)),
                }),
            },
            v1::ValueField {
                name: "idempotency_key".to_owned(),
                field_id: None,
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::StringValue(format!(
                        "retire-live-{next_id}"
                    ))),
                }),
            },
            v1::ValueField {
                name: "value".to_owned(),
                field_id: None,
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::I64Value(next_id as i64)),
                }),
            },
        ];
        fields.sort_by(|a, b| a.name.cmp(&b.name));
        let write_res = client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: next_request_id(),
                    command_name: "SaveRow".to_owned(),
                    expected_contract_version: Some(1),
                    input: Some(v1::Value {
                        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
                    }),
                },
                &app,
            )
            .await;
        assert!(
            write_res.is_ok(),
            "live application write during online backup retirement must succeed without StorageUnavailable, got: {write_res:?}"
        );
        next_id += 1;

        let st = maintenance_status(&mut client, &admin, &retire_op)
            .await
            .expect("retire status")
            .expect("retire receipt");
        if st.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
            break;
        }
        assert!(
            st.phase != v1::OfflineMaintenancePhase::FailedClosed as i32,
            "retire backup failed closed: {st:?}"
        );
        assert!(tokio::time::Instant::now() < deadline, "retire timed out");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !backup_dir.exists(),
        "retired backup directory must be deleted once Succeeded"
    );

    drop(client);
    fixture.stop(&mut primary);
}
