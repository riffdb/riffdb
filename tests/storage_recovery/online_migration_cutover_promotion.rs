//! Promotion of a follower that holds a contract cutover behind unfinished
//! local backfill (`MIG-023`, `REP-005`), over real daemons.
//!
//! The follower is the cutover fixture daemon with its migration backfill held,
//! so the primary's cutover frame stays pending on it for as long as the test
//! needs. Nothing here waits on a timer: every step is a barrier marker, an RPC
//! result, or a bounded poll of one.

use super::*;

const FOLLOWER_HOLD: [u8; 16] = [1; 16];

struct MidBackfillCluster {
    fixture: ClusterFixture,
    hold_dir: PathBuf,
    primary: ChildProcessController,
    follower: ChildProcessController,
    admin: CallMetadata,
    app: CallMetadata,
    fence: CallMetadata,
    target: v1::ReplicationFollowerTarget,
    registration_generation: u64,
    operation: ContractMigrationOperationId,
    /// Candidate bundle, migration bundle and migration hash.
    artifacts: [Vec<u8>; 3],
}

impl ClusterFixture {
    /// The follower as the cutover fixture daemon whose migration backfill
    /// makes no progress until `release.FollowerBackfill` is published.
    fn start_backfill_held_follower(&self, hold_dir: &Path) -> ChildProcessController {
        self.start_backfill_held_follower_with(hold_dir, &[])
    }

    /// As [`Self::start_backfill_held_follower`], with extra fixture
    /// environment (cutover barriers and proposal edges to park at).
    fn start_backfill_held_follower_with(
        &self,
        hold_dir: &Path,
        extra: &[(&str, &std::ffi::OsStr)],
    ) -> ChildProcessController {
        let (process, ready) = self.spawn_backfill_held_follower_with(hold_dir, extra);
        assert!(
            ready.starts_with("riffdbd-ready-v1\t"),
            "the held follower failed to start: {ready}"
        );
        process
    }

    /// Spawns the held follower and returns its first readiness or failure
    /// evidence line without judging it.
    fn spawn_backfill_held_follower_with(
        &self,
        hold_dir: &Path,
        extra: &[(&str, &std::ffi::OsStr)],
    ) -> (ChildProcessController, String) {
        let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-online-cutover-fixture"))
            .expect("cutover fixture bin")
            .clear_environment()
            .arg("--config")
            .expect("arg")
            .arg(self.config("follower"))
            .expect("config arg")
            .arg("--mode")
            .expect("mode")
            .arg("follower")
            .expect("mode value")
            .arg("--log-format")
            .expect("log format")
            .arg("json")
            .expect("log format value")
            .arg("--log-directory")
            .expect("log directory")
            .arg(self.root.path().join("follower-logs"))
            .expect("log directory value")
            .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
            .expect("failure evidence env")
            .env("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR", hold_dir)
            .expect("hold dir env");
        // Every held slice occupies nearly all of its time budget, as real
        // batches do; just short of it, so that consecutive slices drift
        // against the renewal schedule instead of staying aligned with it.
        if hold_dir.join("busy-slices").exists() {
            spec = spec
                .env("RIFFDB_FOLLOWER_BACKFILL_SLICE_BUSY", "99")
                .expect("busy slice env");
        }
        for (name, value) in extra {
            spec = spec.env(name, value).expect("fixture env");
        }
        let process = ChildProcessController::spawn(&spec).expect("spawn held follower");
        let ready = process
            .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
            .expect("held follower ready");
        (process, ready)
    }

    fn append_config(&self, role: &str, section: &str) {
        let mut document = fs::read_to_string(self.config(role)).expect("read config");
        document.push_str(section);
        fs::write(self.config(role), document).expect("write config");
    }

    /// Names of the follower-migration stage files left beside `role`'s store.
    fn follower_stage_files(&self, role: &str) -> Vec<String> {
        let database = self.database(role);
        let prefix = format!(
            ".{}.follower-migration-",
            database
                .file_name()
                .and_then(|name| name.to_str())
                .expect("database file name")
        );
        let mut names: Vec<String> = fs::read_dir(database.parent().expect("database parent"))
            .expect("read database directory")
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| name.starts_with(&prefix))
            .collect();
        names.sort();
        names
    }
}

pub(super) async fn create_fence_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> CallMetadata {
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: next_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(3).as_bytes().to_vec(),
                principal_id: "cutover-matrix-fence-operator".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(
                            v1::capability_permission::Permission::FenceReplicationPrimary(
                                v1::Unit {},
                            ),
                        ),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .expect("create fence capability");
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("expected normal capability");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("expected created capability");
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).expect("bearer"))
}

fn apply_request(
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

impl MidBackfillCluster {
    /// A locally acknowledging primary that has cut over to contract v2, and
    /// its one registered follower still on v1 with that cutover frame
    /// pending behind a held backfill. Under quorum acknowledgement no such
    /// state exists: the primary proposes only once its followers' stages are
    /// ready (`ADR-0380` decision 2), which
    /// `quorum_proposal::a_quorum_primary_proposes_on_readiness_and_withdraws_unprepared_and_refused_attempts`
    /// proves.
    async fn start(label: &str) -> Self {
        Self::start_with(label, None, "", true).await
    }

    /// `primary_replication` restarts the primary with that replication section
    /// once the follower is attached; `follower_replication` is appended to the
    /// follower's configuration before it first starts.
    /// Without `migrate` the cluster is left on contract v1 with no migration.
    async fn start_with(
        label: &str,
        primary_replication: Option<&str>,
        follower_replication: &str,
        migrate: bool,
    ) -> Self {
        let fixture = ClusterFixture::new(label);
        let mut initial = fixture.start("primary", None);
        fixture.stop(&mut initial);
        let (lineage, admin) = fixture.seed_primary_bootstrap();
        let mut primary = fixture.start("primary", None);
        let mut control = fixture.client("primary").await;

        deploy_contract_source(&mut control, &admin, GATE_A_V1).await;
        let replication = fixture
            .create_replication_capability(&mut control, &admin)
            .await;
        fixture.configure_follower(lineage, &replication);
        fixture.append_config("follower", follower_replication);
        let fence = create_fence_capability(&mut control, &admin).await;

        let parent = compile_contract_source(GATE_A_V1).expect("compile v1");
        let candidate = compile_contract_successor(GATE_A_V2, &parent).expect("compile v2");
        let migration = compile_migration_source(GATE_A_MIGRATION, &parent, &candidate)
            .expect("compile migration");
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(parent.clone()).expect("v1"),
            ValidatedContractBundle::from_compiler_bundle(candidate.clone()).expect("v2"),
            migration,
        )
        .expect("plan");
        let app = create_app_and_migration_capability(
            &mut control,
            &admin,
            GATE_A_LINEAGE,
            &candidate,
            0x61,
        )
        .await;

        let target = v1::ReplicationFollowerTarget {
            database_id: lineage.database_id().as_bytes().to_vec(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            hold_id: FOLLOWER_HOLD.to_vec(),
        };
        let Some(v1::register_follower_response::Result::Receipt(registered)) = control
            .register_follower(
                v1::RegisterFollowerRequest {
                    request_id: next_request_id(),
                    target: Some(target.clone()),
                    hold_budget_sequences: 4096,
                    expires_at_application_sequence: None,
                },
                &admin,
            )
            .await
            .expect("register follower")
            .result
        else {
            panic!("follower registration receipt");
        };

        // More rows than one backfill batch holds.
        for id in 1_u64..=85 {
            exec_save_row(&mut control, &app, Some(1), id, (id as i64) * 2).await;
        }

        let hold_dir = fixture.root.path().join("follower-backfill-hold");
        fs::create_dir_all(&hold_dir).expect("create hold dir");
        if !follower_replication.is_empty() {
            // A leased follower's held slices take time, as real ones do.
            fs::write(hold_dir.join("busy-slices"), b"1").expect("busy slices marker");
        }
        let follower = fixture.start_backfill_held_follower(&hold_dir);
        let mut follower_client = fixture.client("follower").await;
        wait_until_entity_present(&mut follower_client, &app, 1, 85, &[2]).await;
        drop(follower_client);

        let mut control = if let Some(section) = primary_replication {
            // From here every acknowledged primary write needs the follower.
            drop(control);
            fixture.stop(&mut primary);
            fixture.append_config("primary", section);
            primary = fixture.start("primary", None);
            let mut control = fixture.client("primary").await;
            // An acknowledged write proves the follower is attached again.
            let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
            let mut probe_id = 500_u64;
            loop {
                let attempt = control
                    .execute(
                        v1::ExecuteCommandRequest {
                            request_id: next_request_id(),
                            command_name: "SaveRow".into(),
                            expected_contract_version: Some(1),
                            input: Some(record_val(vec![
                                (
                                    "idempotency_key",
                                    str_val(&format!("attach-probe-{probe_id}")),
                                ),
                                ("id", u64_val(probe_id)),
                                ("value", i64_val(1)),
                            ])),
                        },
                        &app,
                    )
                    .await;
                match attempt {
                    Ok(_) => break,
                    // No quorum yet, or no lease yet.
                    Err(error) => assert!(
                        matches!(
                            error.public_error().map(|public| public.kind()),
                            Some(
                                PublicErrorKind::OutcomeUnknown
                                    | PublicErrorKind::StorageUnavailable
                            )
                        ),
                        "unexpected failure before the follower attached: {error:?}"
                    ),
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the follower never re-attached to the restarted primary"
                );
                probe_id += 1;
            }
            control
        } else {
            control
        };

        let operation = operation_id(0x71);
        let artifacts = [
            candidate.canonical_bytes().to_vec(),
            plan.canonical_migration_bundle().to_vec(),
            plan.migration_bundle_hash().as_bytes().to_vec(),
        ];
        if migrate {
            // A caught-up follower's acknowledgement is recorded without a
            // pacing rest (ADR-0296 Amendment 1), so the quorum start is
            // released within `quorum_ack_timeout_ms` even under load.
            let accepted = control
                .apply_contract_migration(apply_request(&artifacts, operation), &app)
                .await
                .expect("online migration accepted");
            assert_eq!(
                accepted.disposition,
                v1::ContractMigrationStartDisposition::Accepted as i32
            );
            // The primary cut over on its own and the follower received that
            // frame while its backfill is still held.
            wait_for_barrier_file(&hold_dir, "reached.FollowerCutoverPending").await;
        }
        drop(control);
        Self {
            fixture,
            hold_dir,
            primary,
            follower,
            admin,
            app,
            fence,
            target,
            registration_generation: registered.registration_generation,
            operation,
            artifacts,
        }
    }

    async fn operation_on(
        &self,
        role: &str,
    ) -> Result<Option<v1::ContractMigrationOperation>, Option<PublicErrorKind>> {
        let mut client = self.fixture.client(role).await;
        match client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: next_request_id(),
                    operation_id: self.operation.as_bytes().to_vec(),
                },
                &self.app,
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

    /// Fences the live primary and returns the fence operation to promote under.
    async fn fence_primary(&self) -> Vec<u8> {
        let fence_operation = next_request_id();
        let mut primary = self.fixture.client("primary").await;
        let fenced = primary
            .fence_replication_primary(
                v1::FenceReplicationPrimaryRequest {
                    request_id: next_request_id(),
                    operation_id: fence_operation.clone(),
                    target: Some(self.target.clone()),
                    registration_generation: self.registration_generation,
                },
                &self.fence,
            )
            .await
            .expect("fence the primary");
        assert!(matches!(
            fenced.result,
            Some(v1::fence_replication_primary_response::Result::Receipt(_))
        ));
        fence_operation
    }

    async fn promote_follower(
        &self,
        fence_operation: &[u8],
        lossless_switchover: bool,
    ) -> Result<v1::FollowerPromotionReceipt, Option<PublicErrorKind>> {
        self.promote_follower_with_cutover_loss(fence_operation, lossless_switchover, None)
            .await
    }

    async fn promote_follower_with_cutover_loss(
        &self,
        fence_operation: &[u8],
        lossless_switchover: bool,
        accept_cutover_loss: Option<ContractMigrationOperationId>,
    ) -> Result<v1::FollowerPromotionReceipt, Option<PublicErrorKind>> {
        let mut follower = self.fixture.client("follower").await;
        follower
            .promote_follower(
                v1::PromoteFollowerRequest {
                    request_id: next_request_id(),
                    operation_id: next_request_id(),
                    fence_operation_id: fence_operation.to_vec(),
                    target: Some(self.target.clone()),
                    registration_generation: self.registration_generation,
                    lossless_switchover,
                    accept_cutover_loss_operation_id: accept_cutover_loss
                        .map(|op| op.as_bytes().to_vec())
                        .unwrap_or_default(),
                },
                &self.admin,
            )
            .await
            .map(|response| response.receipt.expect("promotion receipt"))
            .map_err(|error| error.public_error().map(|public| public.kind()))
    }

    /// The follower daemon's `RDB-LOG-0306` records, read once it has stopped.
    fn abandoned_migration_events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(self.fixture.root.path().join("follower-logs/riffdb.log"))
            .expect("follower log")
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("log record"))
            .filter(|record| record["event_code"] == "RDB-LOG-0306")
            .collect()
    }
}

// A follower promoted while it holds a cutover behind unfinished backfill
// becomes a primary on the previous contract. That must be explicit: a
// lossless switchover refuses, an accepted-loss promotion discards the stage
// it can never complete and tells the operator the migration is gone.
// req: MIG-023, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promoting_a_follower_mid_backfill_discards_its_stage_and_reports_the_abandoned_migration()
{
    let mut cluster = MidBackfillCluster::start("promotion-mid-backfill").await;
    assert!(
        !cluster.fixture.follower_stage_files("follower").is_empty(),
        "the follower is staging the migration"
    );
    let fence_operation = cluster.fence_primary().await;

    // The follower has not applied the cutover, so it cannot have applied the
    // fence that follows it: a lossless switchover is refused and nothing moves.
    cluster
        .promote_follower(&fence_operation, true)
        .await
        .expect_err("a follower behind a pending cutover is not lossless");
    let mut follower = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut follower, &cluster.app).await,
        1
    );
    assert!(
        !cluster.fixture.follower_stage_files("follower").is_empty(),
        "a refused promotion leaves the follower's stage alone"
    );
    drop(follower);

    // ADR-0380 decision 15: without naming the held cutover operation via
    // `accept_cutover_loss_operation_id`, even an accepted-loss promotion is
    // refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED`.
    cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect_err("dropping a held cutover without naming it must be refused");

    let receipt = cluster
        .promote_follower_with_cutover_loss(&fence_operation, false, Some(cluster.operation))
        .await
        .expect("an operator may promote and accept the held-cutover loss when named");
    assert_eq!(
        receipt.dropped_cutover_operation_id,
        cluster.operation.as_bytes().to_vec()
    );
    assert_eq!(receipt.history_incarnation, 2);
    let mut promoted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut promoted, &cluster.app).await,
        1,
        "the promoted primary serves the previous contract"
    );
    assert_eq!(
        cluster.fixture.follower_stage_files("follower"),
        Vec::<String>::new(),
        "the stage of the abandoned migration must not be left beside a primary"
    );
    // The new primary accepts writes on the contract it serves.
    exec_save_row(&mut promoted, &cluster.app, Some(1), 7_001, 11).await;
    drop(promoted);

    cluster.fixture.stop(&mut cluster.follower);
    let events = cluster.abandoned_migration_events();
    assert_eq!(events.len(), 1, "one abandoned migration, reported once");
    assert_eq!(events[0]["severity"], "WARN");
    assert_eq!(events[0]["component"], "replication");
    assert_eq!(events[0]["attributes"]["operations"], 1);
    assert_eq!(events[0]["attributes"]["follower_stages_discarded"], true);

    // A restart of the promoted primary finds nothing left to discard.
    cluster.follower = cluster
        .fixture
        .start_backfill_held_follower(&cluster.hold_dir);
    let mut restarted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut restarted, &cluster.app).await,
        1
    );
    drop(restarted);
    cluster.fixture.stop(&mut cluster.follower);
    assert_eq!(cluster.abandoned_migration_events().len(), 1);
    cluster.fixture.stop(&mut cluster.primary);
}

// A database that started as a follower has online maintenance enabled when it
// is promoted, as primary startup enables it. Otherwise an online contract
// migration is admitted and then run as an offline one, which takes the new
// primary out of service. This test stops at the migration having left its
// snapshot in a phase that is neither failed nor aborted.
// req: MIG-022, REP-005, PRT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_primary_runs_an_online_migration_online_and_keeps_serving() {
    let mut cluster =
        MidBackfillCluster::start_with("promoted-primary-migrates", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("promote the caught-up follower");
    let mut promoted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut promoted, &cluster.app).await,
        1
    );

    let accepted = promoted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    // The operation stays observable and progresses as an online migration
    // while ordinary requests keep being served.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let operation = cluster
            .operation_on("follower")
            .await
            .expect("the promoted primary must keep serving during an online migration")
            .expect("the accepted operation is retained");
        assert_ne!(
            operation.online_phase,
            v1::OnlineContractMigrationPhase::Unspecified as i32,
            "the migration must run online, not as an offline apply"
        );
        if operation.online_phase != v1::OnlineContractMigrationPhase::Snapshotting as i32 {
            // Past the snapshot the migration is in progress or has
            // succeeded; a migration that failed or was aborted is not one
            // the promoted primary ran.
            assert!(
                [
                    v1::OnlineContractMigrationPhase::Backfilling,
                    v1::OnlineContractMigrationPhase::CatchingUp,
                    v1::OnlineContractMigrationPhase::CuttingOver,
                    v1::OnlineContractMigrationPhase::Complete,
                ]
                .iter()
                .any(|phase| *phase as i32 == operation.online_phase),
                "the online migration left its snapshot in phase {} (failure {})",
                operation.online_phase,
                operation.failure
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the online migration never left its snapshot phase"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(
        active_contract_version(&mut promoted, &cluster.app).await,
        1
    );
    exec_save_row(&mut promoted, &cluster.app, Some(1), 7_002, 21).await;
    drop(promoted);
    cluster.fixture.stop(&mut cluster.follower);
    cluster.fixture.stop(&mut cluster.primary);
}

impl MidBackfillCluster {
    /// Polls the operation on `role` until its online phase is terminal.
    async fn terminal_online_phase_on(&self, role: &str) -> i32 {
        const TERMINAL: [v1::OnlineContractMigrationPhase; 3] = [
            v1::OnlineContractMigrationPhase::Complete,
            v1::OnlineContractMigrationPhase::FailedClosed,
            v1::OnlineContractMigrationPhase::Aborted,
        ];
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            match self.operation_on(role).await {
                Ok(Some(operation)) => {
                    if TERMINAL
                        .iter()
                        .any(|phase| *phase as i32 == operation.online_phase)
                    {
                        return operation.online_phase;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the online migration stalled in phase {} with a non-terminal receipt",
                        operation.online_phase
                    );
                }
                Ok(None) => panic!("the accepted operation is retained"),
                // A terminal outcome withheld until the quorum holds it.
                Err(kind) => assert_eq!(kind, Some(PublicErrorKind::OutcomeUnknown)),
            }
            tokio::task::yield_now().await;
        }
    }

    /// The contract version a terminal online phase leaves active.
    fn contract_version_after(online_phase: i32) -> u64 {
        if online_phase == v1::OnlineContractMigrationPhase::Complete as i32 {
            2
        } else {
            1
        }
    }

    fn retained_sync_event(
        &self,
        role: &str,
    ) -> Option<riffdb_storage_api::OnlineMigrationReplicationEventV1> {
        riffdb_storage_redb::read_online_migration_sync_event_fixture(
            &self.fixture.database(role),
            self.operation,
        )
        .expect("read the retained migration sync event")
    }
}

// An online migration on a promoted primary never stalls: its receipt reaches
// a terminal phase, the database keeps serving the contract that phase leaves
// active, and the node restarts as a primary. When storage refuses the
// migration's private stage the driver fails the migration closed instead of
// ending its worker with the receipt still claiming progress.
// On catalog V3 the promotion is retired before readiness (ADR-0379), and a
// re-apply of the same operation after restart completes on its receipt.
// req: MIG-020, MIG-022, REP-005, PRT-003, CVT-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_online_migration_on_a_promoted_primary_ends_terminal_and_survives_restart() {
    let mut cluster =
        MidBackfillCluster::start_with("promoted-primary-terminal", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("promote the caught-up follower");
    let mut promoted = cluster.fixture.client("follower").await;
    let accepted = promoted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    let online_phase = cluster.terminal_online_phase_on("follower").await;
    let version = MidBackfillCluster::contract_version_after(online_phase);
    // The routes may be swapped by a cutover; a new connection sees the result.
    drop(promoted);
    let mut promoted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut promoted, &cluster.app).await,
        version
    );
    exec_save_row(&mut promoted, &cluster.app, Some(version), 7_003, 31).await;
    drop(promoted);

    // The terminal receipt is what a restart finds: the node comes back as a
    // primary with nothing to resume.
    cluster.fixture.stop(&mut cluster.follower);
    cluster.follower = cluster
        .fixture
        .start_backfill_held_follower(&cluster.hold_dir);
    assert_eq!(
        cluster.terminal_online_phase_on("follower").await,
        online_phase
    );
    let mut restarted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut restarted, &cluster.app).await,
        version
    );
    let again = restarted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("the same operation re-applies on the restarted primary");
    assert!(
        [
            v1::ContractMigrationStartDisposition::Terminal as i32,
            v1::ContractMigrationStartDisposition::AlreadyApplied as i32,
        ]
        .contains(&again.disposition),
        "a re-apply completes on the original receipt, got {}",
        again.disposition
    );
    exec_save_row(&mut restarted, &cluster.app, Some(version), 7_004, 41).await;
    drop(restarted);
    cluster.fixture.stop(&mut cluster.follower);
    cluster.fixture.stop(&mut cluster.primary);
}

// A primary that was promoted takes a promoted start-up path, which opens
// its store as a source. Killed while its cutover is `Activating`, it must
// resolve the cutover before that open (`ADR-0380` decision 16): the stage
// is committed and renamed over the closed predecessor, and the promoted
// open then opens the successor, which completes the migration.
// req: MIG-022, CQA-008, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_primary_killed_while_activating_restarts_on_the_successor() {
    let mut cluster =
        MidBackfillCluster::start_with("promoted-activating-kill", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("promote the caught-up follower");
    // The promoted primary restarts parked at the durable Activating edge.
    cluster.fixture.stop(&mut cluster.follower);
    let barrier_dir = cluster
        .fixture
        .root
        .path()
        .join("promoted-cutover-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    cluster.follower = cluster.fixture.start_backfill_held_follower_with(
        &cluster.hold_dir,
        &[
            ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_dir.as_os_str()),
            (
                "RIFFDB_CUTOVER_PARK_AT",
                std::ffi::OsStr::new("ActivatingDurable"),
            ),
        ],
    );
    let mut promoted = cluster.fixture.client("follower").await;
    let accepted = promoted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&barrier_dir, "reached.ActivatingDurable").await;
    drop(promoted);
    let _ = cluster
        .follower
        .kill(RPC_TIMEOUT)
        .expect("kill the promoted primary while activating");

    cluster.follower = cluster
        .fixture
        .start_backfill_held_follower(&cluster.hold_dir);
    assert_eq!(
        cluster.terminal_online_phase_on("follower").await,
        v1::OnlineContractMigrationPhase::Complete as i32,
        "the restarted promoted primary completes the held cutover"
    );
    let mut restarted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut restarted, &cluster.app).await,
        2
    );
    exec_save_row(&mut restarted, &cluster.app, Some(2), 7_005, 51).await;
    drop(restarted);
    cluster.fixture.stop(&mut cluster.follower);
    cluster.fixture.stop(&mut cluster.primary);
}

// A promoted primary killed while its cutover is `Proposed` restarts through
// the promoted start-up path, whose restored-source open builds its locator
// index in the background. Start-up must still withdraw the attempt (reason
// `restart`) without exiting, propose again and complete on the successor
// (`ADR-0380` decisions 12 and 16).
// req: CQA-005, CQA-008, MIG-023, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_primary_killed_while_proposed_withdraws_and_completes_after_restart() {
    let mut cluster =
        MidBackfillCluster::start_with("promoted-proposed-kill", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("promote the caught-up follower");
    cluster.fixture.stop(&mut cluster.follower);
    let barrier_dir = cluster
        .fixture
        .root
        .path()
        .join("promoted-proposal-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    cluster.follower = cluster.fixture.start_backfill_held_follower_with(
        &cluster.hold_dir,
        &[
            ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_dir.as_os_str()),
            (
                "RIFFDB_CUTOVER_PARK_AT",
                std::ffi::OsStr::new("ProposalDurable"),
            ),
        ],
    );
    let mut promoted = cluster.fixture.client("follower").await;
    let accepted = promoted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&barrier_dir, "reached.ProposalDurable").await;
    drop(promoted);
    let _ = cluster
        .follower
        .kill(RPC_TIMEOUT)
        .expect("kill the promoted primary while proposed");

    cluster.follower = cluster
        .fixture
        .start_backfill_held_follower(&cluster.hold_dir);
    assert_eq!(
        cluster.terminal_online_phase_on("follower").await,
        v1::OnlineContractMigrationPhase::Complete as i32,
        "the restarted promoted primary withdraws, proposes again and completes"
    );
    let operation = cluster
        .operation_on("follower")
        .await
        .expect("status")
        .expect("the operation is retained");
    assert!(operation.proposal_attempts >= 2, "{operation:?}");
    assert_eq!(
        operation.last_withdrawal,
        v1::OnlineContractMigrationWithdrawal::Restart as i32
    );
    let mut restarted = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut restarted, &cluster.app).await,
        2
    );
    exec_save_row(&mut restarted, &cluster.app, Some(2), 7_006, 52).await;
    drop(restarted);
    cluster.fixture.stop(&mut cluster.follower);
    cluster.fixture.stop(&mut cluster.primary);
}

// An unretired promotion is reconciled by opening the store it promoted, and
// a primary that proposed a cutover retired its promotion before it served
// (`ADR-0379`). An `Activating` receipt beside an unretired promotion is
// therefore contradictory: start-up refuses with the typed finding before it
// opens anything (`ADR-0380` decision 16). The state is assembled from two
// real states of the same node: its store and ledgers cut just before the
// retirement committed, and the `Activating` receipt it wrote after that
// retirement in a later run.
// req: CQA-008, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_activating_cutover_beside_an_unretired_promotion_refuses_start_up() {
    let mut cluster =
        MidBackfillCluster::start_with("activating-unretired-promotion", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    // Cut the promotion just before its retirement commits.
    cluster.fixture.stop(&mut cluster.follower);
    cluster.follower = cluster.fixture.start_backfill_held_follower_with(
        &cluster.hold_dir,
        &[(
            "RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE",
            std::ffi::OsStr::new("audit"),
        )],
    );
    let cut = cluster.promote_follower(&fence_operation, false).await;
    assert!(
        cut.is_err(),
        "no promotion completes before the cut: {cut:?}"
    );
    let exit = cluster
        .follower
        .wait_for_exit(RPC_TIMEOUT)
        .expect("the cut ends the follower");
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&exit.status),
        Some(6),
        "the cut aborts the promotion before its retirement commits"
    );
    let root = cluster.fixture.root.path().to_path_buf();
    let node_dirs = ["follower", "follower-backups", "follower-projections"];
    let unretired = root.join("unretired-node");
    for dir in node_dirs {
        copy_tree(&root.join(dir), &unretired.join(dir));
    }

    // A later run retires the promotion, proposes, and is killed Activating.
    let barrier_dir = root.join("unretired-cutover-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    cluster.follower = cluster.fixture.start_backfill_held_follower_with(
        &cluster.hold_dir,
        &[
            ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_dir.as_os_str()),
            (
                "RIFFDB_CUTOVER_PARK_AT",
                std::ffi::OsStr::new("ActivatingDurable"),
            ),
        ],
    );
    let mut promoted = cluster.fixture.client("follower").await;
    let accepted = promoted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&barrier_dir, "reached.ActivatingDurable").await;
    drop(promoted);
    let _ = cluster
        .follower
        .kill(RPC_TIMEOUT)
        .expect("kill the promoted primary while activating");
    let online = find_dir_named(&root.join("follower-backups"), "online_migrations")
        .expect("the Activating receipt's directory");
    let relative = online
        .strip_prefix(root.join("follower-backups"))
        .expect("inside the backup root")
        .to_path_buf();
    let activating = root.join("activating-receipt");
    copy_tree(&online, &activating);

    // The node's unretired state, with that Activating receipt beside it.
    for dir in node_dirs {
        fs::remove_dir_all(root.join(dir)).expect("remove the node state");
        copy_tree(&unretired.join(dir), &root.join(dir));
    }
    let planted = root.join("follower-backups").join(relative);
    let _ = fs::remove_dir_all(&planted);
    copy_tree(&activating, &planted);

    let (mut refused, evidence) = cluster
        .fixture
        .spawn_backfill_held_follower_with(&cluster.hold_dir, &[]);
    assert_eq!(
        evidence, "riffdbd-test-failure-v1\tkind=activating_cutover_beside_unretired_promotion",
        "start-up refuses the contradictory state with the typed finding"
    );
    let exit = refused
        .wait_for_exit(RPC_TIMEOUT)
        .expect("the refused start exits");
    assert!(!exit.status.success());
    assert!(
        fs::read_dir(&planted).expect("the receipt is kept").count() > 0,
        "the receipt is left for the operator"
    );
    cluster.fixture.stop(&mut cluster.primary);
}

/// Copies a node's directory tree, keeping each directory's permissions.
fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create the copy");
    fs::set_permissions(to, fs::metadata(from).expect("tree metadata").permissions())
        .expect("keep the directory permissions");
    for entry in fs::read_dir(from).expect("read the tree") {
        let entry = entry.expect("tree entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            let _ = fs::copy(entry.path(), &target).expect("copy a file");
        }
    }
}

/// The first directory named `name` under `root`, depth-first and bounded.
fn find_dir_named(root: &Path, name: &str) -> Option<PathBuf> {
    let mut pending = vec![(root.to_path_buf(), 0_u8)];
    while let Some((dir, depth)) = pending.pop() {
        for entry in fs::read_dir(&dir).ok()? {
            let entry = entry.ok()?;
            if !entry.file_type().ok()?.is_dir() {
                continue;
            }
            if entry.file_name() == name {
                return Some(entry.path());
            }
            if depth < 4 {
                pending.push((entry.path(), depth + 1));
            }
        }
    }
    None
}

/// The last application commit `role` reports.
async fn last_commit(fixture: &ClusterFixture, role: &str, meta: &CallMetadata) -> Option<u64> {
    fixture
        .client(role)
        .await
        .stats(
            v1::StatsRequest {
                request_id: next_request_id(),
            },
            meta,
        )
        .await
        .expect("statistics")
        .last_commit_sequence
}

/// The operation as `role` reports it once it is terminal there, reduced to
/// what an exactly-once application fixes.
async fn applied_on(
    cluster: &MidBackfillCluster,
    role: &str,
) -> (Vec<u8>, Vec<u8>, i32, i32, i32, u64) {
    cluster.terminal_online_phase_on(role).await;
    let operation = cluster
        .operation_on(role)
        .await
        .expect("operation status")
        .expect("the operation is retained");
    (
        operation.operation_id,
        operation.input_hash,
        operation.kind,
        operation.phase,
        operation.online_phase,
        operation.changed_rows,
    )
}

// After a catalog V3 promotion an online migration completes on the promoted
// primary while a follower seeded from it replicates it, and re-applying the
// same operation on the primary, before and after either node restarts,
// completes on the original receipt: no second application on the primary
// or on its follower, whose contract version, application frontier and
// retained migration sync event stay exactly the primary's.
// req: PRT-003, CVT-005, MIG-022, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_operation_reapply_completes_once_on_the_promoted_primary_and_its_follower() {
    let mut cluster =
        MidBackfillCluster::start_with("promoted-reapply-follower", None, "", false).await;
    let fence_operation = cluster.fence_primary().await;
    let promoted = cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("promote the caught-up follower");
    // The former primary is retired; its port serves a new follower whose
    // store, sidecars and runtime role live in their own directory.
    cluster.fixture.stop(&mut cluster.primary);
    let root = cluster.fixture.root.path().to_path_buf();
    let node = root.join("reapply-follower");
    fs::create_dir(&node).expect("follower directory");
    fs::create_dir(root.join("reapply-follower-backups")).expect("backups");
    let hold = [2_u8; 16];
    let mut control = cluster.fixture.client("follower").await;
    let Some(v1::register_follower_response::Result::Receipt(_)) = control
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: cluster.target.database_id.clone(),
                    history_incarnation: promoted.history_incarnation,
                    leadership_epoch: promoted.leadership_epoch,
                    hold_id: hold.to_vec(),
                }),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &cluster.admin,
        )
        .await
        .expect("register the new follower")
        .result
    else {
        panic!("new follower registration receipt");
    };
    drop(control);
    let database_id = riffdb_types::DatabaseId::from_bytes(
        cluster
            .target
            .database_id
            .clone()
            .try_into()
            .expect("database id"),
    )
    .expect("database id");
    let config = cluster
        .fixture
        .render_config("primary")
        .replace(
            &format!("{:?}", cluster.fixture.database("primary")),
            &format!("{:?}", node.join("follower.redb")),
        )
        .replace(
            &format!("{:?}", cluster.fixture.backups("primary")),
            &format!("{:?}", root.join("reapply-follower-backups")),
        )
        .replace(
            &format!("{:?}", cluster.fixture.projections("primary")),
            &format!("{:?}", root.join("reapply-follower-projections")),
        )
        + &format!(
            r#"
[server.replication_source]
endpoint = {endpoint:?}
trust_root = {trust:?}
server_name = "127.0.0.1"
credential_file = {credential:?}
database = "default"
database_id = "{database_id}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = "{hold}"
"#,
            endpoint = cluster.fixture.endpoint("follower"),
            trust = root.join("ca.crt"),
            credential = root.join("replication.token"),
            incarnation = promoted.history_incarnation,
            epoch = promoted.leadership_epoch,
            hold = "02".repeat(16),
        );
    fs::write(cluster.fixture.config("primary"), config).expect("new follower config");
    cluster.primary = cluster.fixture.start("primary", Some("follower"));

    let mut primary = cluster.fixture.client("follower").await;
    let accepted = primary
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("online migration accepted on the promoted primary");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    drop(primary);
    let applied = applied_on(&cluster, "follower").await;
    let version = MidBackfillCluster::contract_version_after(applied.4);

    // Re-apply the same operation, then check both nodes, at each restart.
    for restart in [None, Some("follower"), Some("primary")] {
        match restart {
            Some("follower") => {
                cluster.fixture.stop(&mut cluster.follower);
                cluster.follower = cluster
                    .fixture
                    .start_backfill_held_follower(&cluster.hold_dir);
            }
            Some(_) => {
                cluster.fixture.stop(&mut cluster.primary);
                cluster.primary = cluster.fixture.start("primary", Some("follower"));
            }
            None => {}
        }
        let before = last_commit(&cluster.fixture, "follower", &cluster.admin).await;
        let again = cluster
            .fixture
            .client("follower")
            .await
            .apply_contract_migration(
                apply_request(&cluster.artifacts, cluster.operation),
                &cluster.app,
            )
            .await
            .expect("the same operation re-applies");
        assert!(
            [
                v1::ContractMigrationStartDisposition::Terminal as i32,
                v1::ContractMigrationStartDisposition::AlreadyApplied as i32,
            ]
            .contains(&again.disposition),
            "{restart:?}: a re-apply completes on the original receipt, got {}",
            again.disposition
        );
        assert_eq!(
            last_commit(&cluster.fixture, "follower", &cluster.admin).await,
            before,
            "{restart:?}: a re-apply commits nothing"
        );
        assert_eq!(
            applied_on(&cluster, "follower").await,
            applied,
            "{restart:?}"
        );
        // The follower applied the operation exactly as the primary did, and
        // reaches the primary's application frontier and nothing past it.
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        while last_commit(&cluster.fixture, "primary", &cluster.admin).await != before {
            assert!(
                std::time::Instant::now() < deadline,
                "{restart:?}: the follower never reached the primary's frontier"
            );
            tokio::task::yield_now().await;
        }
        // The follower applies a replicated cutover after its own local
        // backfill, so its contract switches once that completes.
        let mut follower = cluster.fixture.client("primary").await;
        wait_for_follower_contract_version(
            &mut follower,
            &cluster.app,
            version,
            deadline,
            &format!("{restart:?}"),
        )
        .await;
        assert_eq!(
            last_commit(&cluster.fixture, "primary", &cluster.admin).await,
            before,
            "{restart:?}: the follower applied nothing past the primary"
        );
    }
    cluster.fixture.stop(&mut cluster.primary);
    cluster.fixture.stop(&mut cluster.follower);
    // A follower serves no operation status, so its store is read once both
    // have stopped: it holds the primary's one sync event for the operation,
    // the cutover of a completed migration or the abort of any other end.
    let retained = cluster.retained_sync_event("follower");
    assert_eq!(
        riffdb_storage_redb::read_online_migration_sync_event_fixture(
            &node.join("follower.redb"),
            cluster.operation,
        )
        .expect("read the follower's sync event"),
        retained
    );
    if applied.4 == v1::OnlineContractMigrationPhase::Complete as i32 {
        assert!(matches!(
            retained,
            Some(riffdb_storage_api::OnlineMigrationReplicationEventV1::Cutover(_))
        ));
    } else {
        assert!(matches!(
            retained,
            Some(riffdb_storage_api::OnlineMigrationReplicationEventV1::Abort(_))
        ));
    }
}

// The previous primary's unfinished migration reaches a follower as a
// replicated `Prepare`. Promotion abandons that migration, and nothing would
// ever finish the row: it would pin retention at its anchor for good. The
// promoted primary replaces it with an `Abort`, and the same operation can be
// requested again without resuming from the abandoned anchor.
// req: MIG-023, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promotion_aborts_the_abandoned_migrations_prepare_and_the_operation_can_be_requested_again()
 {
    use riffdb_storage_api::OnlineMigrationReplicationEventV1 as Event;
    let mut cluster = MidBackfillCluster::start("promotion-aborts-prepare").await;
    let fence_operation = cluster.fence_primary().await;
    cluster
        .promote_follower_with_cutover_loss(&fence_operation, false, Some(cluster.operation))
        .await
        .expect("an operator may promote and accept the held-cutover loss when named");
    let mut promoted = cluster.fixture.client("follower").await;
    exec_save_row(&mut promoted, &cluster.app, Some(1), 7_005, 51).await;
    drop(promoted);
    cluster.fixture.stop(&mut cluster.follower);
    assert!(
        matches!(
            cluster.retained_sync_event("follower"),
            Some(Event::Abort(_))
        ),
        "the abandoned migration's Prepare must not outlive the promotion"
    );

    cluster.follower = cluster
        .fixture
        .start_backfill_held_follower(&cluster.hold_dir);
    let mut restarted = cluster.fixture.client("follower").await;
    let accepted = restarted
        .apply_contract_migration(
            apply_request(&cluster.artifacts, cluster.operation),
            &cluster.app,
        )
        .await
        .expect("the abandoned operation is accepted again");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    drop(restarted);
    let online_phase = cluster.terminal_online_phase_on("follower").await;
    cluster.fixture.stop(&mut cluster.follower);
    // A completed migration leaves its cutover; any other end leaves an abort.
    let retained = cluster.retained_sync_event("follower");
    if online_phase == v1::OnlineContractMigrationPhase::Complete as i32 {
        assert!(matches!(retained, Some(Event::Cutover(_))));
    } else {
        assert!(matches!(retained, Some(Event::Abort(_))));
    }
    cluster.fixture.stop(&mut cluster.primary);
}
