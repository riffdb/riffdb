//! The primary's cutover proposal on a real daemon (`ADR-0380` decisions 7,
//! 10, 12 and 16): every swap goes through a durable `Proposed` receipt and a
//! durable `Activating` one, a process killed at each edge converges to the
//! predecessor with the stage kept or to the activated successor, and a pause
//! or abort that finds the receipt `Proposed` is a withdrawal the driver
//! commits before the pause or abort.

use super::*;

/// A real primary with a running online migration, its driver parked at an
/// `ADR-0380` proposal edge or just before the proposal.
struct ParkedProposal {
    fixture: ClusterFixture,
    barrier_dir: PathBuf,
    primary: ChildProcessController,
    client: RiffDbClient,
    app_meta: CallMetadata,
    admin_meta: CallMetadata,
    operation_id: ContractMigrationOperationId,
    /// With [`ParkedProposal::start_fenceable`]: the fence capability, the
    /// registered follower target and its registration generation.
    fence: Option<(CallMetadata, v1::ReplicationFollowerTarget, u64)>,
}

/// Where the driver parks: the proposal edges of the fixture daemon, or the
/// final tail capture before any proposal.
#[derive(Clone, Copy, Debug)]
enum ParkAt {
    BeforeProposal,
    Edge(&'static str),
}

impl ParkAt {
    fn reached(self) -> String {
        match self {
            Self::BeforeProposal => "reached.AfterFinalTailCapture".to_owned(),
            Self::Edge(point) => format!("reached.{point}"),
        }
    }

    fn release(self) -> String {
        match self {
            Self::BeforeProposal => "release.AfterFinalTailCapture".to_owned(),
            Self::Edge(point) => format!("release.{point}"),
        }
    }
}

const ROWS: u64 = 12;

impl ParkedProposal {
    async fn start(label: &str, seed: u8, park: ParkAt) -> Self {
        Self::start_inner(label, seed, &[park], false, &[]).await
    }

    /// As [`Self::start`], with the fixture daemon given `env` as well.
    async fn start_with_env(
        label: &str,
        seed: u8,
        park: ParkAt,
        env: &[(&'static str, &'static str)],
    ) -> Self {
        Self::start_inner(label, seed, &[park], false, env).await
    }

    /// As [`Self::start`], parked at each of `parks` in turn, with a follower
    /// registered and a fence capability made before the migration starts.
    async fn start_fenceable(label: &str, seed: u8, parks: &[ParkAt]) -> Self {
        Self::start_inner(label, seed, parks, true, &[]).await
    }

    async fn start_inner(
        label: &str,
        seed: u8,
        parks: &[ParkAt],
        fenceable: bool,
        env: &[(&'static str, &'static str)],
    ) -> Self {
        let park = parks[0];
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (lineage, admin_meta) = fixture.seed_primary_bootstrap();

        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let migration = compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle)
            .expect("compile mig");
        let cand_bytes = v2_bundle.canonical_bytes().to_vec();
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1"),
            ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2"),
            migration,
        )
        .expect("plan");
        let mig_bytes = plan.canonical_migration_bundle().to_vec();

        let edges = parks
            .iter()
            .filter_map(|park| match park {
                ParkAt::Edge(point) => Some(*point),
                ParkAt::BeforeProposal => None,
            })
            .collect::<Vec<_>>()
            .join(",");
        let mut envs: Vec<(&str, &str)> = env.to_vec();
        if parks
            .iter()
            .any(|park| matches!(park, ParkAt::BeforeProposal))
        {
            envs.push(("RIFFDB_CUTOVER_PAUSE_AFTER_TAIL", "1"));
        }
        if !edges.is_empty() {
            envs.push(("RIFFDB_CUTOVER_PARK_AT", edges.as_str()));
        }
        let primary = fixture.start_cutover_fixture(&barrier_dir, &envs);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
        let app_meta = create_union_capability(
            &mut client,
            &admin_meta,
            GATE_A_LINEAGE,
            &v1_bundle,
            &v2_bundle,
            seed,
        )
        .await;
        for id in 1..=ROWS {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
        }
        let fence = if fenceable {
            let fence_meta =
                super::promotion_mid_backfill::create_fence_capability(&mut client, &admin_meta)
                    .await;
            let target = v1::ReplicationFollowerTarget {
                database_id: lineage.database_id().as_bytes().to_vec(),
                history_incarnation: lineage.history_incarnation(),
                leadership_epoch: lineage.leadership_epoch().get(),
                hold_id: [7_u8; 16].to_vec(),
            };
            let Some(v1::register_follower_response::Result::Receipt(registered)) = client
                .register_follower(
                    v1::RegisterFollowerRequest {
                        request_id: next_request_id(),
                        target: Some(target.clone()),
                        hold_budget_sequences: 4096,
                        expires_at_application_sequence: None,
                    },
                    &admin_meta,
                )
                .await
                .expect("register follower")
                .result
            else {
                panic!("follower registration receipt");
            };
            Some((fence_meta, target, registered.registration_generation))
        } else {
            None
        };
        let operation_id = operation_id(seed.wrapping_add(1));
        let apply = client
            .apply_contract_migration(
                v1::ApplyContractMigrationRequest {
                    request_id: next_request_id(),
                    operation_id: operation_id.as_bytes().to_vec(),
                    candidate_bundle: cand_bytes,
                    migration_bundle: mig_bytes,
                    confirmation:
                        v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
                    confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                    offline: false,
                },
                &app_meta,
            )
            .await
            .expect("ApplyContractMigration accepted online");
        assert_eq!(
            apply.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );
        wait_for_barrier_file(&barrier_dir, &park.reached()).await;
        Self {
            fixture,
            barrier_dir,
            primary,
            client,
            app_meta,
            admin_meta,
            operation_id,
            fence,
        }
    }

    fn maintenance(&self) -> RedbMaintenanceStorage {
        RedbMaintenanceStorage::open(
            self.fixture.database("primary"),
            self.fixture.backups("primary"),
        )
        .expect("open maintenance")
        .0
    }

    fn receipt(&self) -> riffdb_storage_api::OnlineContractMigrationReceiptV1 {
        self.maintenance()
            .read_online_contract_migration_receipt(self.operation_id)
            .expect("read receipt")
            .expect("the receipt exists")
    }

    fn stage_exists(&self) -> bool {
        self.maintenance()
            .online_contract_migration_stage_path(self.operation_id)
            .expect("stage path")
            .is_file()
    }

    fn sidecar_exists(&self) -> bool {
        self.maintenance()
            .online_contract_migration_proposal_sidecar_path(self.operation_id)
            .exists()
    }

    /// Kills the parked daemon, restarts a plain one and waits for the
    /// migration to finish there.
    async fn kill_and_restart_to_success(&mut self, phase_at_kill: OnlineMigrationPhaseV1) {
        let _ = self
            .primary
            .kill(RPC_TIMEOUT)
            .expect("kill the parked daemon");
        assert_eq!(
            self.receipt().current_phase(),
            phase_at_kill,
            "the daemon was killed at the edge under test"
        );
        self.primary = self.fixture.start("primary", None);
        self.client = self.fixture.client("primary").await;
        let terminal =
            wait_for_migration_terminal(&mut self.client, &self.app_meta, self.operation_id).await;
        assert_eq!(
            terminal.phase,
            v1::ContractMigrationPhase::Succeeded as i32,
            "the restarted primary converges to the successor: {terminal:?}"
        );
        self.assert_successor_serves().await;
    }

    async fn assert_successor_serves(&mut self) {
        assert_eq!(
            active_contract_version(&mut self.client, &self.app_meta).await,
            2
        );
        for id in 1..=ROWS {
            let value = (id * 3) as i64;
            assert_eq!(
                read_row_i64_fields(&mut self.client, &self.app_meta, id, &[2, 3]).await,
                Some(vec![value, value * 2]),
                "row {id} migrated exactly once"
            );
        }
    }

    fn stop(&mut self) {
        self.fixture.stop(&mut self.primary);
    }

    /// `P` of the attempt in flight, from its proposal sidecar. The daemon
    /// holds the maintenance storage, so the file is read directly.
    fn proposed_predecessor(&self) -> riffdb_storage_api::ChangelogHistoryPointV3 {
        let name = self.operation_id.to_string();
        let mut pending = vec![self.fixture.root.path().to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(&directory).expect("read directory").flatten() {
                let path = entry.path();
                if !entry.file_type().expect("file type").is_dir() {
                    continue;
                }
                if entry.file_name().to_str() == Some(name.as_str()) {
                    let bytes = fs::read(path.join("online-proposal-v1"))
                        .expect("read the proposal sidecar");
                    return riffdb_storage_api::OnlineMigrationProposalSidecarV1::decode_recovering(
                        &bytes,
                    )
                    .expect("decode the proposal sidecar")
                    .sidecar
                    .cutover()
                    .predecessor();
                }
                pending.push(path);
            }
        }
        panic!("no directory for the operation");
    }

    /// The stopped primary's changelog transactions after `after`, in order.
    fn transactions_after(
        &self,
        after: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Vec<riffdb_storage_api::AuthoritativeTransactionV3> {
        let ports = open_primary_ports(&self.fixture.database("primary"));
        let snapshot = ports.published_changelog_snapshot_v3().expect("snapshot");
        let lineage = snapshot
            .authoritative_state_v3()
            .expect("state")
            .history()
            .lineage();
        let mut cursor = snapshot
            .changelog_receipts_v3(lineage, after)
            .expect("receipts after P");
        let mut transactions = Vec::new();
        while let Some(transaction) = cursor.next_receipt().expect("next receipt") {
            assert!(transactions.len() < 64, "bounded history after P");
            transactions.push(transaction);
        }
        transactions
    }
}

// A primary killed before the proposal, while proposed, after the durable
// activating phase and before its rename, and after the rename converges:
// while proposed to the predecessor with the attempt withdrawn and the stage
// kept, then a later attempt; after activating to the successor.
// req: CQA-008, MIG-022, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_killed_at_each_proposal_edge_converges_to_the_predecessor_or_the_successor() {
    // (park point, attempts once complete, the last withdrawal)
    use OnlineMigrationPhaseV1::{Activating, CatchingUp, Proposed};
    let cases = [
        (ParkAt::BeforeProposal, CatchingUp, 1, None),
        (
            ParkAt::Edge("ProposalDurable"),
            Proposed,
            2,
            Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Restart),
        ),
        (ParkAt::Edge("ActivatingDurable"), Activating, 1, None),
        (
            ParkAt::Edge("CutoverCommittedBeforeRename"),
            Activating,
            1,
            None,
        ),
        (
            ParkAt::Edge("RenamedBeforeSuccessorOpen"),
            Activating,
            1,
            None,
        ),
    ];
    for (index, (park, phase_at_kill, attempts, withdrawal)) in cases.into_iter().enumerate() {
        let seed = 0x40 + u8::try_from(index).expect("case index") * 4;
        let mut parked = ParkedProposal::start(&format!("proposal-kill-{index}"), seed, park).await;
        parked.kill_and_restart_to_success(phase_at_kill).await;
        parked.stop();
        let receipt = parked.receipt();
        assert_eq!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Complete,
            "{park:?}"
        );
        assert_eq!(receipt.proposal_attempts(), attempts, "{park:?}");
        assert_eq!(receipt.last_withdrawal(), withdrawal, "{park:?}");
        assert!(!parked.stage_exists(), "{park:?}: the stage is gone");
        assert!(!parked.sidecar_exists(), "{park:?}: the sidecar is gone");
    }
}

// A live swap goes through Proposed and Activating, one attempt, and leaves
// neither stage nor sidecar.
// req: MIG-022, CQA-008
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_swap_proposes_activates_and_completes_in_one_attempt() {
    let mut parked =
        ParkedProposal::start("proposal-live", 0x70, ParkAt::Edge("ProposalDurable")).await;
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    for edge in [
        "ActivatingDurable",
        "CutoverCommittedBeforeRename",
        "RenamedBeforeSuccessorOpen",
    ] {
        assert!(
            parked.barrier_dir.join(format!("reached.{edge}")).exists(),
            "the swap passed {edge}"
        );
    }
    parked.assert_successor_serves().await;
    parked.stop();
    let receipt = parked.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Complete);
    assert_eq!(receipt.proposal_attempts(), 1);
    assert_eq!(receipt.last_withdrawal(), None);
    assert!(!parked.stage_exists());
    assert!(!parked.sidecar_exists());
}

// While a proposal waits the predecessor keeps serving: reads and the
// migration status answer at once, a write parks without failing, and once
// the proposal activates the parked write completes on the successor.
// req: CQA-004, CQA-007, MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn while_proposed_reads_and_status_answer_and_a_write_parks_until_the_successor() {
    const ANSWER: std::time::Duration = std::time::Duration::from_secs(2);
    let mut parked =
        ParkedProposal::start("proposal-park", 0x74, ParkAt::Edge("ProposalDurable")).await;

    let parked_write = {
        let mut client = parked.client.clone();
        let meta = parked.app_meta.clone();
        tokio::spawn(async move {
            exec_save_row(&mut client, &meta, None, ROWS + 1, 7).await;
        })
    };
    for id in 1..=ROWS {
        let value = (id * 3) as i64;
        let row = tokio::time::timeout(
            ANSWER,
            read_row_i64_fields(&mut parked.client, &parked.app_meta, id, &[2]),
        )
        .await
        .unwrap_or_else(|_| panic!("a read of row {id} parked while proposed"));
        assert_eq!(row, Some(vec![value]), "the predecessor serves row {id}");
    }
    let status = tokio::time::timeout(
        ANSWER,
        parked.client.get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        ),
    )
    .await
    .expect("the migration status parked while proposed")
    .expect("the migration status answers while proposed");
    assert!(status.result.is_some());
    assert!(
        !parked_write.is_finished(),
        "a write was answered while the proposal was open"
    );

    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    parked_write.await.expect("the parked write completes");
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    parked.assert_successor_serves().await;
    assert!(
        read_row_i64_fields(&mut parked.client, &parked.app_meta, ROWS + 1, &[2])
            .await
            .is_some(),
        "the parked write landed on the generation that survived"
    );
    parked.stop();
}

async fn control_while_proposed(
    parked: &mut ParkedProposal,
    abort: bool,
) -> v1::ContractMigrationOperation {
    let mut control = parked.fixture.client("primary").await;
    let meta = parked.app_meta.clone();
    let operation = parked.operation_id.as_bytes().to_vec();
    let call = tokio::spawn(async move {
        if abort {
            match control
                .abort_contract_migration(
                    v1::AbortContractMigrationRequest {
                        request_id: next_request_id(),
                        operation_id: operation,
                    },
                    &meta,
                )
                .await
                .expect("abort while proposed")
                .result
            {
                Some(v1::abort_contract_migration_response::Result::Found(found)) => found,
                other => panic!("abort answered {other:?}"),
            }
        } else {
            match control
                .pause_contract_migration(
                    v1::PauseContractMigrationRequest {
                        request_id: next_request_id(),
                        operation_id: operation,
                    },
                    &meta,
                )
                .await
                .expect("pause while proposed")
                .result
            {
                Some(v1::pause_contract_migration_response::Result::Found(found)) => found,
                other => panic!("pause answered {other:?}"),
            }
        }
    });
    // The control found the receipt Proposed and asked the driver to
    // withdraw before the driver decides.
    wait_for_barrier_file(&parked.barrier_dir, "reached.WithdrawalRequested").await;
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    let answered = call.await.expect("control task");
    assert!(
        parked
            .barrier_dir
            .join("reached.WithdrawalCommitted")
            .exists(),
        "the driver committed the withdrawal before the control answered"
    );
    assert!(
        !parked
            .barrier_dir
            .join("reached.ActivatingDurable")
            .exists(),
        "a withdrawn attempt never activates"
    );
    answered
}

// Pause of a Proposed attempt is a withdrawal committed by the driver, then
// the pause; the stage is kept, and resume proposes again and completes.
// req: CQA-005, MIG-022, MIG-023, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pause_while_proposed_withdraws_keeps_the_stage_and_resume_proposes_again() {
    let mut parked =
        ParkedProposal::start("proposal-pause", 0x80, ParkAt::Edge("ProposalDurable")).await;
    // A write that parks on the open proposal is answered by the predecessor
    // once the withdrawal releases it: the predecessor never closed.
    let parked_write = {
        let mut client = parked.client.clone();
        let meta = parked.app_meta.clone();
        tokio::spawn(async move {
            exec_save_row(&mut client, &meta, Some(1), ROWS + 1, 5).await;
        })
    };
    let paused = control_while_proposed(&mut parked, false).await;
    parked_write
        .await
        .expect("the parked write is answered by the predecessor");
    assert_eq!(
        read_row_i64_fields(&mut parked.client, &parked.app_meta, ROWS + 1, &[2]).await,
        Some(vec![5]),
        "the parked write committed on the predecessor"
    );
    assert_eq!(
        paused.online_phase,
        v1::OnlineContractMigrationPhase::Paused as i32,
        "{paused:?}"
    );
    assert_eq!(
        active_contract_version(&mut parked.client, &parked.app_meta).await,
        1,
        "the predecessor still serves"
    );
    parked.stop();
    let receipt = parked.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Paused);
    assert_eq!(receipt.proposal_attempts(), 1);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Paused)
    );
    assert!(parked.stage_exists(), "the withdrawal kept the stage");
    assert!(!parked.sidecar_exists(), "the drained sidecar is gone");
    let backup = receipt.backup_name().cloned();
    match riffdb_storage_redb::read_online_migration_sync_event_fixture(
        &parked.fixture.database("primary"),
        parked.operation_id,
    )
    .expect("read sync row")
    .expect("sync row")
    {
        riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) => {
            assert_eq!(prepare.withdrawn_attempt(), NonZeroU64::new(1));
        }
        other => panic!("the withdrawal rewrites the Prepare, found {other:?}"),
    }

    parked.primary = parked.fixture.start("primary", None);
    parked.client = parked.fixture.client("primary").await;
    let resumed = parked
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect("resume");
    assert!(matches!(
        resumed.result,
        Some(v1::resume_contract_migration_response::Result::Found(_))
    ));
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    parked.assert_successor_serves().await;
    parked.stop();
    let receipt = parked.receipt();
    assert_eq!(receipt.proposal_attempts(), 2, "the resume proposed again");
    assert_eq!(receipt.backup_name().cloned(), backup, "no new snapshot");
}

// Abort of a Proposed attempt is a withdrawal committed by the driver, then
// the abort, which discards the stage.
// req: CQA-005, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abort_while_proposed_withdraws_and_then_discards() {
    let mut parked =
        ParkedProposal::start("proposal-abort", 0x90, ParkAt::Edge("ProposalDurable")).await;
    let aborted = control_while_proposed(&mut parked, true).await;
    assert_eq!(
        aborted.online_phase,
        v1::OnlineContractMigrationPhase::Aborted as i32,
        "{aborted:?}"
    );
    assert_eq!(
        aborted.failure,
        v1::ContractMigrationFailureClass::OperatorAborted as i32
    );
    assert_eq!(
        active_contract_version(&mut parked.client, &parked.app_meta).await,
        1
    );
    parked.stop();
    let receipt = parked.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Aborted);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Aborted)
    );
    assert!(!parked.stage_exists(), "abort discards the stage");
    assert!(!parked.sidecar_exists());
}

// A primary fence is a control the open proposal admits, and it commits past
// `P`. The driver then finds the predecessor's tail moved and does not
// activate `C`, which would discard the fence. A fenced primary commits no
// withdrawal either, so the attempt ends where it stands: the receipt stays
// `Proposed` with the stage unpublished, and the parked write is answered by
// the fenced predecessor.
// req: MIG-022, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_committed_while_proposed_ends_the_attempt_instead_of_activating() {
    let mut parked =
        ParkedProposal::start_fenceable("proposal-fence", 0xa0, &[ParkAt::Edge("ProposalDurable")])
            .await;
    let predecessor = parked.proposed_predecessor();
    let (fence_meta, target, registration_generation) =
        parked.fence.clone().expect("fenceable start");
    let fenced = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        parked.client.fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                target: Some(target),
                registration_generation,
            },
            &fence_meta,
        ),
    )
    .await
    .expect("the fence parked on the open proposal")
    .expect("the fence commits while proposed");
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    let parked_write = {
        let mut client = parked.client.clone();
        let meta = parked.app_meta.clone();
        tokio::spawn(async move {
            client
                .execute(
                    v1::ExecuteCommandRequest {
                        request_id: next_request_id(),
                        command_name: "SaveRow".into(),
                        expected_contract_version: Some(1),
                        input: Some(record_val(vec![
                            ("idempotency_key", str_val("after-the-fence")),
                            ("id", u64_val(ROWS + 1)),
                            ("value", i64_val(1)),
                        ])),
                    },
                    &meta,
                )
                .await
                .is_ok()
        })
    };
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    assert!(
        !parked_write.await.expect("the parked write is answered"),
        "the fenced predecessor refuses the parked write"
    );
    assert!(
        !parked
            .barrier_dir
            .join("reached.ActivatingDurable")
            .exists(),
        "an attempt the predecessor moved past never activates"
    );
    let _ = parked
        .primary
        .kill(RPC_TIMEOUT)
        .expect("kill the parked daemon");
    let receipt = parked.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Proposed);
    assert_eq!(receipt.proposal_attempts(), 1);
    assert_eq!(receipt.last_withdrawal(), None);
    assert!(parked.stage_exists(), "the unpublished stage is kept");
    // ADR-0380 Amendment 1: the fence was admitted whole. Its Started audit
    // is the first transaction after P, its PrimaryFence follows, its
    // terminal audit follows that, and no withdrawal was committed.
    {
        use riffdb_storage_api::ChangelogAttributionV3 as A;
        let transactions = parked.transactions_after(predecessor);
        let attributions: Vec<_> = transactions.iter().map(|t| t.attribution()).collect();
        assert_eq!(
            transactions.first().map(|t| t.binding().predecessor),
            Some(Some(predecessor.sequence())),
            "the history continues from P: {attributions:?}"
        );
        let audit = |attribution: &A| {
            matches!(
                attribution,
                A::JournaledServiceAudit | A::DirectApplicationOrServiceAuditGroup
            )
        };
        assert!(
            attributions.first().is_some_and(audit),
            "the fence's Started audit is the first transaction after P: {attributions:?}"
        );
        let fence = attributions
            .iter()
            .position(|attribution| *attribution == A::PrimaryFence)
            .unwrap_or_else(|| panic!("the fence committed after P: {attributions:?}"));
        assert_eq!(
            fence, 1,
            "the fence follows its Started audit: {attributions:?}"
        );
        assert!(
            attributions.get(fence + 1).is_some_and(audit),
            "the fence's terminal audit committed after it: {attributions:?}"
        );
        assert!(
            !attributions.contains(&A::ContractMigrationBatch),
            "a fenced attempt commits no withdrawal: {attributions:?}"
        );
    }
    // The fence passed the Proposed backstops (it ends the attempt by
    // design), and the ended attempt took them off.
    assert_eq!(
        fs::read_to_string(parked.barrier_dir.join("backstops.proposed")).expect("backstops"),
        "store=true coordinator=true"
    );
    assert_eq!(
        fs::read_to_string(parked.barrier_dir.join("backstops.withdrawn")).expect("backstops"),
        "store=false coordinator=false"
    );
}

// A primary fence that reaches the coordinator once the activation critical
// section has checked the tail at `P` is refused retryably, before storage:
// the coordinator backstop is set in the same critical section as the store
// flag and the durable `Activating` phase, so the fence can neither commit
// past `P` and be discarded by the rename nor be lost. The swap completes,
// and the fence retried afterwards commits on the successor.
// req: MIG-022, MIG-023, CQA-007
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_racing_activating_is_refused_retryably_and_completes_on_the_successor() {
    const ANSWER: std::time::Duration = std::time::Duration::from_secs(10);
    let mut parked = ParkedProposal::start_fenceable(
        "proposal-fence-activating",
        0xa4,
        &[ParkAt::Edge("SealedBeforeActivating")],
    )
    .await;
    let (fence_meta, target, registration_generation) =
        parked.fence.clone().expect("fenceable start");
    let fence_request = || v1::FenceReplicationPrimaryRequest {
        request_id: next_request_id(),
        operation_id: next_request_id(),
        target: Some(target.clone()),
        registration_generation,
    };
    // The gate still admits controls here: the fence reaches the sealed
    // coordinator while the critical section holds the writer lease.
    let mut racing = {
        let mut client = parked.client.clone();
        let meta = fence_meta.clone();
        let request = fence_request();
        tokio::spawn(async move { client.fence_replication_primary(request, &meta).await })
    };
    let first = tokio::time::timeout(ANSWER, &mut racing).await;
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("SealedBeforeActivating").release(),
    );
    let (answered_while_sealed, racing) = match first {
        Ok(joined) => (true, joined.expect("the racing fence task")),
        Err(_) => (false, racing.await.expect("the racing fence task")),
    };
    assert!(
        answered_while_sealed,
        "the fence waited for the writer lease instead of being refused by the backstop"
    );
    match racing {
        Err(error) => assert_eq!(
            error.public_error().map(riffdb_errors::PublicError::kind),
            Some(riffdb_errors::PublicErrorKind::StorageUnavailable),
            "the racing fence is refused retryably: {error:?}"
        ),
        Ok(response) => panic!(
            "a fence admitted past the tail check committed on the predecessor, \
             and the rename discards it: {response:?}"
        ),
    }

    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert!(
        parked
            .barrier_dir
            .join("reached.ActivatingDurable")
            .exists(),
        "the swap went on after the refusal"
    );
    parked.assert_successor_serves().await;
    let retried = tokio::time::timeout(
        ANSWER,
        parked
            .client
            .fence_replication_primary(fence_request(), &fence_meta),
    )
    .await
    .expect("the retried fence is answered")
    .expect("the retried fence commits on the successor");
    assert!(matches!(
        retried.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    parked.stop();
    let receipt = parked.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Complete);
    assert_eq!(receipt.proposal_attempts(), 1);
}

// The withdrawal is the predecessor's first transaction after `P`, ahead of
// the write parked on the open proposal and of anything a resumed worker
// commits: the gate releases only after it commits. The fixture lets any
// caller the gate has already released finish before the withdrawal
// commits, so a release ahead of the withdrawal would put the parked write
// first in the changelog.
// req: CQA-005, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_withdrawal_is_the_first_transaction_after_p_ahead_of_every_released_write() {
    use riffdb_storage_api::ChangelogAttributionV3 as A;
    let mut parked = ParkedProposal::start_with_env(
        "proposal-withdrawal-order",
        0xb0,
        ParkAt::Edge("ProposalDurable"),
        &[("RIFFDB_CUTOVER_FINISH_RELEASED_BEFORE_WITHDRAWAL", "1")],
    )
    .await;
    let predecessor = parked.proposed_predecessor();
    // Decision 5: the backstops are set from the moment the receipt is
    // Proposed, not only at Activating.
    assert_eq!(
        fs::read_to_string(parked.barrier_dir.join("backstops.proposed"))
            .expect("the proposal reported its backstops"),
        "store=true coordinator=true",
        "the store flag and the coordinator backstop are set while Proposed"
    );
    let parked_write = {
        let mut client = parked.client.clone();
        let meta = parked.app_meta.clone();
        tokio::spawn(async move {
            exec_save_row(&mut client, &meta, Some(1), ROWS + 1, 5).await;
        })
    };
    wait_for_barrier_file(&parked.barrier_dir, "gate-parked.1").await;
    let pause = {
        let mut control = parked.fixture.client("primary").await;
        let meta = parked.app_meta.clone();
        let operation = parked.operation_id.as_bytes().to_vec();
        tokio::spawn(async move {
            control
                .pause_contract_migration(
                    v1::PauseContractMigrationRequest {
                        request_id: next_request_id(),
                        operation_id: operation,
                    },
                    &meta,
                )
                .await
        })
    };
    wait_for_barrier_file(&parked.barrier_dir, "reached.WithdrawalRequested").await;
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    let paused = pause.await.expect("pause task");
    parked_write
        .await
        .expect("the parked write is answered by the predecessor");
    parked.stop();

    let transactions = parked.transactions_after(predecessor);
    let attributions: Vec<_> = transactions.iter().map(|t| t.attribution()).collect();
    let first = transactions.first().expect("a transaction after P");
    assert_eq!(
        first.binding().predecessor,
        Some(predecessor.sequence()),
        "the history continues from P"
    );
    assert_eq!(
        first.attribution(),
        A::ContractMigrationBatch,
        "the transaction after P is the withdrawal, ahead of every released write and \
         resumed worker: {attributions:?}"
    );
    let write = transactions
        .iter()
        .position(|transaction| {
            transaction.binding().covered_frontier.application()
                != transaction.binding().predecessor_frontier.application()
        })
        .unwrap_or_else(|| panic!("the parked write committed after P: {attributions:?}"));
    assert!(write > 0, "the parked write follows the withdrawal");
    assert_eq!(
        fs::read_to_string(parked.barrier_dir.join("backstops.withdrawn"))
            .expect("the withdrawal reported its backstops"),
        "store=false coordinator=false",
        "the committed withdrawal cleared the store flag and the coordinator backstop"
    );
    match paused.expect("pause while proposed").result {
        Some(v1::pause_contract_migration_response::Result::Found(found)) => assert_eq!(
            found.online_phase,
            v1::OnlineContractMigrationPhase::Paused as i32,
            "{found:?}"
        ),
        other => panic!("pause answered {other:?}"),
    }
    match riffdb_storage_redb::read_online_migration_sync_event_fixture(
        &parked.fixture.database("primary"),
        parked.operation_id,
    )
    .expect("read sync row")
    .expect("sync row")
    {
        riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) => {
            assert_eq!(prepare.withdrawn_attempt(), NonZeroU64::new(1));
        }
        other => panic!("the withdrawal rewrites the Prepare, found {other:?}"),
    }
}

// ADR-0380 decision 4: offline maintenance bypasses admission, so while a
// proposal is open each start answers the typed retryable refusal and admits
// nothing; once the attempt ends the cutover completes undisturbed.
// req: MIG-022, CQA-004
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_maintenance_is_refused_retryably_while_a_proposal_is_open() {
    let mut parked = ParkedProposal::start(
        "proposal-maintenance",
        0xc0,
        ParkAt::Edge("ProposalDurable"),
    )
    .await;
    let admin = parked.admin_meta.clone();
    let operation = |seed: u8| operation_id(seed).as_bytes().to_vec();
    let backup = parked
        .client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: next_request_id(),
                operation_id: operation(0xc8),
                backup_name: "backup-while-proposed".into(),
            },
            &admin,
        )
        .await
        .expect("CreateOfflineBackup returns typed BUSY while Proposed");
    assert_eq!(
        backup.disposition,
        v1::OfflineMaintenanceStartDisposition::Busy as i32,
        "CreateOfflineBackup is refused BUSY while Proposed: {backup:?}"
    );
    assert!(backup.operation.is_none(), "{backup:?}");
    let backup_busy = backup
        .busy
        .expect("BUSY backup response carries MaintenanceBusy");
    assert_eq!(
        backup_busy.holder,
        v1::MaintenanceHolderKind::ContractMigration as i32
    );
    assert_eq!(
        backup_busy.holder_operation_id,
        parked.operation_id.as_bytes().to_vec()
    );

    let scrub = parked
        .client
        .start_offline_storage_scrub(
            v1::StartOfflineStorageScrubRequest {
                request_id: next_request_id(),
                operation_id: operation(0xc9),
            },
            &admin,
        )
        .await
        .expect("StartOfflineStorageScrub returns typed BUSY while Proposed");
    assert_eq!(
        scrub.disposition,
        v1::OfflineMaintenanceStartDisposition::Busy as i32,
        "StartOfflineStorageScrub is refused BUSY while Proposed: {scrub:?}"
    );
    assert!(scrub.operation.is_none(), "{scrub:?}");
    let scrub_busy = scrub
        .busy
        .expect("BUSY scrub response carries MaintenanceBusy");
    assert_eq!(
        scrub_busy.holder,
        v1::MaintenanceHolderKind::ContractMigration as i32
    );
    assert_eq!(
        scrub_busy.holder_operation_id,
        parked.operation_id.as_bytes().to_vec()
    );
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    parked.stop();
}

// ADR-0380 decision 13: a demotion (the first phase of a switchover) while a
// proposal is open answers the typed retryable refusal at once, instead of
// queueing behind the attempt and running when it ends; the attempt then
// completes and the node is still the primary.
// req: MIG-022, CQA-004
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_demotion_while_proposed_is_refused_retryably_and_the_cutover_completes() {
    let mut parked = ParkedProposal::start_fenceable(
        "proposal-demotion",
        0xd0,
        &[ParkAt::Edge("ProposalDurable")],
    )
    .await;
    let (fence_meta, target, registration_generation) =
        parked.fence.clone().expect("fenceable start");
    let demoted = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        parked.client.demote_primary_to_follower(
            v1::DemotePrimaryToFollowerRequest {
                request_id: next_request_id(),
                fence_operation_id: next_request_id(),
                target: Some(target),
                registration_generation,
                new_source_endpoint: String::new(),
                new_source_server_name: String::new(),
                new_follower_hold_id: Vec::new(),
                new_leadership_epoch: 0,
                handoff_promotion_receipt: Vec::new(),
                new_source_trust_root_path: String::new(),
                new_source_credential_path: String::new(),
            },
            &fence_meta,
        ),
    )
    .await
    .expect("the demotion is answered while the proposal is open, not queued behind it");
    let error = demoted.expect_err("a demotion is refused while Proposed");
    assert_eq!(
        error.public_error().map(|public| public.kind()),
        Some(PublicErrorKind::StorageUnavailable),
        "{error:?}"
    );
    release_barrier_file(
        &parked.barrier_dir,
        &ParkAt::Edge("ProposalDurable").release(),
    );
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    // Still the primary, serving the successor.
    parked.assert_successor_serves().await;
    parked.stop();
}

// ADR-0380 decisions 12 and 16: a primary restarted while Proposed commits
// the withdrawal and the attempt's written-ahead audit intents before its
// transport serves. A write sent while start-up is parked before that
// reconcile commits after the withdrawal, never ahead of it.
// req: CQA-005, CQA-006, REP-005
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_while_proposed_withdraws_before_the_transport_serves() {
    use riffdb_storage_api::ChangelogAttributionV3 as A;
    let mut parked = ParkedProposal::start(
        "proposal-restart-order",
        0xe0,
        ParkAt::Edge("ProposalDurable"),
    )
    .await;
    let predecessor = parked.proposed_predecessor();
    let _ = parked
        .primary
        .kill(RPC_TIMEOUT)
        .expect("kill the parked daemon");
    assert_eq!(
        parked.receipt().current_phase(),
        OnlineMigrationPhaseV1::Proposed
    );
    for marker in ["reached.ProposalDurable", "release.ProposalDurable"] {
        let _ = fs::remove_file(parked.barrier_dir.join(marker));
    }
    // Start-up parks before it reconciles; readiness follows the reconcile.
    parked.primary = parked.fixture.spawn_cutover_fixture(
        &parked.barrier_dir,
        &[("RIFFDB_CUTOVER_PARK_STARTUP_RECONCILE", "1")],
    );
    wait_for_barrier_file(&parked.barrier_dir, "reached.BeforeStartupReconcile").await;
    let write = {
        let mut client = parked.fixture.client("primary").await;
        let meta = parked.app_meta.clone();
        tokio::spawn(async move {
            loop {
                let answer = client
                    .execute(
                        v1::ExecuteCommandRequest {
                            request_id: next_request_id(),
                            command_name: "SaveRow".into(),
                            expected_contract_version: None,
                            input: Some(record_val(vec![
                                ("idempotency_key", str_val("restart-order-write")),
                                ("id", u64_val(ROWS + 1)),
                                ("value", i64_val(7)),
                            ])),
                        },
                        &meta,
                    )
                    .await;
                match answer {
                    Ok(response) => return response.commit_sequence,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        })
    };
    // Give a serving transport every chance to commit the write while the
    // reconcile is parked; a transport that does not serve yet cannot.
    let early = tokio::time::timeout(Duration::from_secs(3), async {
        while !write.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    release_barrier_file(&parked.barrier_dir, "release.BeforeStartupReconcile");
    parked
        .primary
        .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .expect("the restarted primary becomes ready");
    let committed = write.await.expect("the write task");
    assert!(committed > 0);
    assert!(
        !early,
        "the restarted primary answered a write before it withdrew the Proposed attempt"
    );
    parked.client = parked.fixture.client("primary").await;
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    parked.stop();

    let transactions = parked.transactions_after(predecessor);
    let attributions: Vec<_> = transactions.iter().map(|t| t.attribution()).collect();
    let withdrawal = transactions
        .iter()
        .position(|t| t.attribution() == A::ContractMigrationBatch)
        .unwrap_or_else(|| panic!("no withdrawal after P: {attributions:?}"));
    let write = transactions
        .iter()
        .position(|t| {
            t.binding().covered_frontier.application()
                != t.binding().predecessor_frontier.application()
        })
        .unwrap_or_else(|| panic!("the write committed after P: {attributions:?}"));
    assert!(
        withdrawal < write,
        "the withdrawal commits ahead of every write the restarted primary serves: \
         {attributions:?}"
    );
    assert!(
        transactions[..withdrawal]
            .iter()
            .all(|t| matches!(t.attribution(), A::DirtyActivation | A::CleanClose)),
        "only start-up's own activation precedes the withdrawal: {attributions:?}"
    );
}
