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
    operation_id: ContractMigrationOperationId,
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
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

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

        let envs: Vec<(&str, &str)> = match park {
            ParkAt::BeforeProposal => vec![("RIFFDB_CUTOVER_PAUSE_AFTER_TAIL", "1")],
            ParkAt::Edge(point) => vec![("RIFFDB_CUTOVER_PARK_AT", point)],
        };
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
            operation_id,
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
