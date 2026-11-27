//! Promotion of a follower that holds a contract cutover behind unfinished
//! local backfill (`MIG-023`, `REP-005`), over real daemons.
//!
//! The follower is the cutover fixture daemon with its migration backfill held,
//! so the primary's cutover frame stays pending on it for as long as the test
//! needs. Nothing here waits on a timer: every step is a barrier marker, an RPC
//! result, or a bounded poll of one.

use super::*;

const FOLLOWER_HOLD: [u8; 16] = [1; 16];
const QUORUM_ACK_TIMEOUT_MS: u64 = 1_000;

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
    /// Taken before the migration was requested, so before its cutover frame.
    migration_requested_at: std::time::Instant,
    /// Candidate bundle, migration bundle and migration hash.
    artifacts: [Vec<u8>; 3],
}

impl ClusterFixture {
    /// The follower as the cutover fixture daemon whose migration backfill
    /// makes no progress until `release.FollowerBackfill` is published.
    fn start_backfill_held_follower(&self, hold_dir: &Path) -> ChildProcessController {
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
        let process = ChildProcessController::spawn(&spec).expect("spawn held follower");
        let ready = process
            .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
            .expect("held follower ready");
        assert!(ready.starts_with("riffdbd-ready-v1\t"));
        process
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

fn quorum_section() -> String {
    format!(
        "\n[server.replication]\ncommit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\n"
    )
}

/// Resolves an `OutcomeUnknown` migration start through the status read. The
/// operation is found in a phase still in progress, or, once the primary has
/// cut over on its own, the read withholds that terminal phase until a
/// follower acknowledges it and answers `OutcomeUnknown` itself. Both prove the
/// start was accepted; a start that never committed is not found.
async fn resolve_unknown_start(
    control: &mut RiffDbClient,
    app: &CallMetadata,
    operation: ContractMigrationOperationId,
) {
    let status = control
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
            },
            app,
        )
        .await;
    match status {
        Ok(response) => match response.result {
            Some(v1::get_contract_migration_operation_response::Result::Found(found)) => {
                assert_eq!(found.operation_id, operation.as_bytes().to_vec());
                assert_eq!(
                    found.failure,
                    v1::ContractMigrationFailureClass::Unspecified as i32,
                    "the accepted start has not failed"
                );
            }
            other => panic!("the unknown migration start was not accepted: {other:?}"),
        },
        Err(error) => assert_eq!(
            error.public_error().map(|public| public.kind()),
            Some(PublicErrorKind::OutcomeUnknown),
            "the status read resolves the unknown start: {error:?}"
        ),
    }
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
    /// A quorum-acknowledging primary (one follower required) that has cut
    /// over to contract v2, and its one registered follower still on v1 with
    /// that cutover frame pending behind a held backfill.
    async fn start(label: &str) -> Self {
        Self::start_with(label, Some(&quorum_section()), "", true).await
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
        let migration_requested_at = std::time::Instant::now();
        if migrate {
            match control
                .apply_contract_migration(apply_request(&artifacts, operation), &app)
                .await
            {
                Ok(accepted) => assert_eq!(
                    accepted.disposition,
                    v1::ContractMigrationStartDisposition::Accepted as i32
                ),
                // A quorum primary releases the start only once a follower has
                // durably acknowledged it, within `quorum_ack_timeout_ms`; past
                // that the documented answer is `OutcomeUnknown`, and the
                // follower's acknowledgement may still be recorded later. The
                // status read resolves it.
                Err(error)
                    if error.public_error().map(|public| public.kind())
                        == Some(PublicErrorKind::OutcomeUnknown) =>
                {
                    resolve_unknown_start(&mut control, &app, operation).await;
                }
                Err(error) => panic!("online migration accepted: {error:?}"),
            }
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
            migration_requested_at,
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

// A cutover is committed by the primary's background driver, after the quorum
// wait of the request that started the migration. Its success is an outcome:
// under quorum acknowledgement it must not be reported while no follower holds
// the cutover, because a failover would then lose a reported cutover.
// req: MIG-023, REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_primary_withholds_cutover_success_until_a_follower_has_applied_it() {
    let mut cluster = MidBackfillCluster::start("cutover-success-needs-quorum").await;
    let mut follower = cluster.fixture.client("follower").await;
    assert_eq!(
        active_contract_version(&mut follower, &cluster.app).await,
        1,
        "the follower still holds the cutover behind its backfill"
    );
    assert_eq!(
        cluster.operation_on("primary").await,
        Err(Some(PublicErrorKind::OutcomeUnknown)),
        "a cutover no follower has applied must not be reported as succeeded"
    );

    // Once the follower finishes its backfill it applies the pending cutover
    // and acknowledges it, and the same poll reports the outcome.
    release_barrier_file(&cluster.hold_dir, "release.FollowerBackfill");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let succeeded = loop {
        match cluster.operation_on("primary").await {
            Ok(Some(operation)) => break operation,
            Ok(None) => panic!("the migration operation disappeared"),
            Err(kind) => assert_eq!(kind, Some(PublicErrorKind::OutcomeUnknown)),
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the cutover outcome was never released after the follower caught up"
        );
    };
    assert_eq!(
        succeeded.phase,
        v1::ContractMigrationPhase::Succeeded as i32
    );
    assert_eq!(
        active_contract_version(&mut follower, &cluster.app).await,
        2,
        "the released outcome implies a follower that applied the cutover"
    );
    assert_eq!(
        cluster.fixture.follower_stage_files("follower"),
        Vec::<String>::new(),
        "a completed follower cutover leaves no stage behind"
    );
    drop(follower);
    cluster.fixture.stop(&mut cluster.follower);
    cluster.fixture.stop(&mut cluster.primary);
    assert!(
        cluster.abandoned_migration_events().is_empty(),
        "a follower that completed its cutover abandoned nothing"
    );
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

    let receipt = cluster
        .promote_follower(&fence_operation, false)
        .await
        .expect("an operator may promote and accept the loss");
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

const SILENCED_ELECTION_TIMEOUT: Duration = Duration::from_millis(4_000);
const SILENCED_LEASE: Duration = Duration::from_millis(1_000);

/// A follower that is the only voter, holding a cutover behind its backfill
/// and renewing against a live primary without automatic failover of its own.
async fn sole_voter_behind_a_pending_cutover(label: &str) -> MidBackfillCluster {
    MidBackfillCluster::start_with(
        label,
        None,
        &format!(
            "\n[server.replication]\nauto_failover = true\nlease_duration_ms = {}\nelection_timeout_ms = {}\nvoters = [\"01010101010101010101010101010101\"]\n",
            SILENCED_LEASE.as_millis(),
            SILENCED_ELECTION_TIMEOUT.as_millis()
        ),
        true,
    )
    .await
}

/// Waits for the follower to have promoted itself after its primary fell
/// silent at `silenced`, and checks when it did.
async fn expect_self_election_after_silence(
    cluster: &MidBackfillCluster,
    silenced: std::time::Instant,
) {
    let mut follower = cluster.fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        // The route is unavailable while the promotion swaps the graph.
        if let Ok(stats) = follower
            .stats(
                v1::StatsRequest {
                    request_id: next_request_id(),
                },
                &cluster.admin,
            )
            .await
            && stats
                .replication
                .as_ref()
                .map(|replication| replication.role)
                == Some(v1::ReplicationRole::Primary as i32)
        {
            assert_eq!(stats.history_incarnation, 2);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a follower whose renewals go unanswered must elect during its backfill"
        );
        tokio::task::yield_now().await;
    }
    // The last frame arrived after the migration was requested and every
    // answered renewal is later still; this voter has rank zero, so no election
    // can start within one plain election timeout of that instant.
    let since_last_frame = cluster.migration_requested_at.elapsed();
    assert!(
        since_last_frame >= SILENCED_ELECTION_TIMEOUT,
        "the election started {since_last_frame:?} after the last frame, inside the election timeout"
    );
    // Nor is it late. The election is due one timeout after the last answered
    // renewal, which precedes the silence, and the last unanswered renewal is
    // sent before that; the vote waits only for that renewal's exclusion of
    // 1.05 lease periods. It is not spent on a refusal and repeated a whole
    // election timeout later, which is what two timeouts would mean.
    let since_silence = silenced.elapsed();
    assert!(
        since_silence < SILENCED_ELECTION_TIMEOUT * 2,
        "the follower promoted {since_silence:?} after its primary fell silent"
    );

    // As a primary whose only configured voter is itself it holds no lease and
    // serves no reads; what it promoted on is visible in what it discarded:
    // the stage of the cutover it never applied.
    assert_eq!(
        cluster.fixture.follower_stage_files("follower"),
        Vec::<String>::new()
    );
}

// While a cutover waits on local backfill the follower reads no frames; its
// evidence of the primary is the renewals the primary answers. When the
// primary dies the renewals are refused and the normal election timeout
// applies from the last answered one or the last frame (`F-48`): the backfill
// neither hastens nor suspends the election, and as the only voter here the
// follower wins, on the contract it had applied.
// req: REP-005, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_a_pending_cutover_elects_on_time_when_its_primary_dies() {
    let mut cluster = sole_voter_behind_a_pending_cutover("pending-cutover-election-bound").await;
    // The primary dies with its cutover frame pending on the only voter.
    assert!(
        !cluster
            .primary
            .kill(RPC_TIMEOUT)
            .expect("kill the primary")
            .status
            .success()
    );
    let silenced = std::time::Instant::now();
    expect_self_election_after_silence(&cluster, silenced).await;
    cluster.fixture.stop(&mut cluster.follower);
    assert_eq!(cluster.abandoned_migration_events().len(), 1);
}

// The same when the primary does not die but stops answering: its listener
// still accepts connections, so every renewal blocks for its open timeout
// instead of being refused. The election is neither earlier nor later.
// req: REP-005, MIG-023
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_a_pending_cutover_elects_on_time_when_its_primary_stops_answering() {
    let mut cluster = sole_voter_behind_a_pending_cutover("pending-cutover-blackholed").await;
    // Stop, not kill: the kernel keeps accepting on the primary's socket.
    let config = cluster.fixture.config("primary");
    let primary_pid = fs::read_dir("/proc")
        .expect("read the process table")
        .filter_map(|entry| {
            entry
                .ok()?
                .file_name()
                .into_string()
                .ok()?
                .parse::<u32>()
                .ok()
        })
        .find(|pid| {
            fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|cmdline| {
                cmdline
                    .split(|byte| *byte == 0)
                    .any(|argument| argument == config.as_os_str().as_encoded_bytes())
            })
        })
        .expect("the primary daemon process");
    let stopped = std::process::Command::new("kill")
        .args(["-STOP", &primary_pid.to_string()])
        .status()
        .expect("signal the primary");
    assert!(stopped.success());
    let silenced = std::time::Instant::now();
    expect_self_election_after_silence(&cluster, silenced).await;
    cluster.fixture.stop(&mut cluster.follower);
    assert!(
        !cluster
            .primary
            .kill(RPC_TIMEOUT)
            .expect("kill the stopped primary")
            .status
            .success()
    );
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

// A follower finishing its backfill behind a pending cutover reads no frames,
// but it keeps renewing its acknowledgement of the position it already holds.
// A leased primary therefore keeps its lease, and each renewal the primary
// answers is the follower's evidence that it is alive: however long the
// backfill runs, the follower starts no election against it.
// req: REP-005, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewing_voter_behind_a_pending_cutover_keeps_its_primary_leased_and_unchallenged() {
    const LEASE: Duration = Duration::from_millis(1_000);
    const ELECTION_TIMEOUT: Duration = Duration::from_millis(2_000);
    let replication = format!(
        "\n[server.replication]\nauto_failover = true\nlease_duration_ms = {}\nelection_timeout_ms = {}\nvoters = [\"01010101010101010101010101010101\"]\n",
        LEASE.as_millis(),
        ELECTION_TIMEOUT.as_millis()
    );
    let mut cluster = MidBackfillCluster::start_with(
        "lease-during-pending-cutover",
        Some(&replication),
        &replication,
        true,
    )
    .await;
    let mut primary = cluster.fixture.client("primary").await;
    let mut follower = cluster.fixture.client("follower").await;
    // Many lease periods and several election timeouts pass with the cutover
    // still pending on the only voter, which could elect itself alone. Every
    // primary read below is admitted only under a valid lease.
    let observed_until = std::time::Instant::now() + ELECTION_TIMEOUT * 5;
    while std::time::Instant::now() < observed_until {
        assert_eq!(active_contract_version(&mut primary, &cluster.app).await, 2);
        let stats = follower
            .stats(
                v1::StatsRequest {
                    request_id: next_request_id(),
                },
                &cluster.admin,
            )
            .await
            .expect("the follower keeps serving while it backfills");
        assert_eq!(
            stats.replication.map(|replication| replication.role),
            Some(v1::ReplicationRole::Follower as i32),
            "a follower whose renewals the primary answers must not elect itself"
        );
        tokio::task::yield_now().await;
    }

    // The follower then finishes, applies the cutover it held, and the pair
    // serves the new contract with the primary never having fenced.
    release_barrier_file(&cluster.hold_dir, "release.FollowerBackfill");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while active_contract_version(&mut follower, &cluster.app).await != 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the follower never applied the pending cutover"
        );
        tokio::task::yield_now().await;
    }
    exec_save_row(&mut primary, &cluster.app, Some(2), 7_003, 31).await;
    drop(primary);
    drop(follower);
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
        while active_contract_version(&mut follower, &cluster.app).await != version {
            assert!(
                std::time::Instant::now() < deadline,
                "{restart:?}: the follower never applied the operation"
            );
            tokio::task::yield_now().await;
        }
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
        .promote_follower(&fence_operation, false)
        .await
        .expect("an operator may promote and accept the loss");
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
