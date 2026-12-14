//! The primary's side of the contract cutover quorum on a real daemon
//! (`ADR-0380` decisions 1, 2, 10, 11 and 12). A scripted follower speaks
//! the `StreamChangelog` protocol revision 2 for a registered follower hold:
//! the quorum primary proposes only once it reports stage readiness, and
//! withdraws an attempt nobody prepared at its deadline and one the follower
//! refused.

use super::*;
use riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient;
use riffdb_storage_api::{
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
    OnlineMigrationProposalSidecarV1, OnlineMigrationWithdrawalReasonV1,
};

/// The hold `ClusterFixture::configure_follower` names.
pub(super) const FOLLOWER: [u8; 16] = [1; 16];
const ROWS: u64 = 12;
/// The proposal deadline is `min(park ceiling - swap budget, this)`.
const QUORUM_ACK_TIMEOUT_MS: u64 = 2_000;

fn frontier(value: Option<u64>) -> Option<v1::FrontierPosition> {
    Some(v1::FrontierPosition {
        position: Some(match value {
            Some(value) => v1::frontier_position::Position::AppliedThrough(value),
            None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
        }),
    })
}

fn position(point: ChangelogHistoryPointV3) -> v1::ReplicationPosition {
    v1::ReplicationPosition {
        transaction_sequence: point.sequence().get(),
        history_hash: point.history_hash().to_vec(),
        application_frontier: frontier(point.frontier().application().map(|v| v.get())),
        administration_frontier: frontier(point.frontier().administration().map(|v| v.get())),
    }
}

/// What one scripted open reports.
#[derive(Clone, Default)]
pub(super) struct Reports {
    pub(super) stage_ready: Option<ContractMigrationOperationId>,
    pub(super) prepared: Option<v1::CutoverAttempt>,
    pub(super) refused: Option<v1::CutoverPrepareRefusal>,
}

/// A registered follower hold driven by the test over raw gRPC. It follows
/// the frames it receives, as a follower applies them, and opens after the
/// last of them.
pub(super) struct ScriptedFollower {
    channel: tonic::transport::Channel,
    token: String,
    history: Arc<std::sync::Mutex<ChangelogHistoryStateV3>>,
    /// Every `cutover_held` notice received, in order.
    held: Arc<std::sync::Mutex<Vec<v1::CutoverAttempt>>>,
}

/// One open stream, drained in the background while it is held.
pub(super) struct OpenStream {
    reader: tokio::task::JoinHandle<()>,
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl ScriptedFollower {
    async fn connect(
        fixture: &ClusterFixture,
        token: String,
        history: ChangelogHistoryStateV3,
    ) -> Self {
        use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
        let channel = Endpoint::from_shared(fixture.endpoint("primary"))
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(5))
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("127.0.0.1")
                    .ca_certificate(Certificate::from_pem(
                        fs::read(fixture.root.path().join("ca.crt")).expect("ca"),
                    )),
            )
            .expect("tls")
            .connect()
            .await
            .expect("connect");
        Self {
            channel,
            token,
            history: Arc::new(std::sync::Mutex::new(history)),
            held: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    /// The follower's applied tail.
    pub(super) fn tail(&self) -> ChangelogHistoryPointV3 {
        self.history.lock().expect("history").tail()
    }

    /// The held notices received so far.
    pub(super) fn held(&self) -> Vec<v1::CutoverAttempt> {
        self.held.lock().expect("held notices").clone()
    }

    /// Opens the follower's stream with `reports`, again whenever it is
    /// refused or ends, after the last frame received, as a follower
    /// reconnects; each open renews the report. Every frame it applies is
    /// acknowledged on the open stream (`ADR-0413` decision 2), which renews
    /// the report's position.
    pub(super) fn open(&self, reports: Reports) -> OpenStream {
        self.spawn(reports, Arc::clone(&self.history), false)
    }

    /// Opens one stream with `reports` and does not reopen it when it ends.
    /// It acknowledges only at its open, never on the stream.
    fn open_once(&self, reports: Reports) -> OpenStream {
        self.spawn(reports, Arc::clone(&self.history), true)
    }

    /// Opens one stream after `state` with `reports`, as a second connection
    /// of the follower that has not seen its newer frames yet. The stream
    /// follows its own copy of the history and is not reopened.
    fn open_once_at(&self, state: ChangelogHistoryStateV3, reports: Reports) -> OpenStream {
        self.spawn(reports, Arc::new(std::sync::Mutex::new(state)), true)
    }

    fn spawn(
        &self,
        reports: Reports,
        history: Arc<std::sync::Mutex<ChangelogHistoryStateV3>>,
        once: bool,
    ) -> OpenStream {
        let token = self.token.clone();
        let channel = self.channel.clone();
        let held = Arc::clone(&self.held);
        let reader = tokio::spawn(async move {
            loop {
                let state = *history.lock().expect("history");
                let lineage = state.lineage();
                let mut message = v1::StreamChangelogRequest {
                    request_id: next_request_id(),
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: lineage.history_incarnation(),
                    leadership_epoch: lineage.leadership_epoch().get(),
                    readable_format: ChangelogFrameV3::IDENTITY.into(),
                    catalog_digest: lineage.catalog_digest().to_vec(),
                    after: Some(position(state.tail())),
                    maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
                    maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
                    follower_hold_id: FOLLOWER.to_vec(),
                    replication_protocol: 3,
                    ..Default::default()
                };
                message.stage_ready_operation_id = reports
                    .stage_ready
                    .map(|operation| operation.as_bytes().to_vec())
                    .unwrap_or_default();
                message.prepared_cutover = reports.prepared.clone();
                message.prepare_refused = reports.refused.clone();
                // The open, then an acknowledgement of each applied frame.
                let (acknowledge, acknowledgements) =
                    tokio::sync::mpsc::unbounded_channel::<v1::ReplicationPosition>();
                let requests = futures_util::stream::unfold(
                    (Some(message), acknowledgements),
                    |(open, mut acknowledgements)| async move {
                        let request = match open {
                            Some(open) => v1::replication_stream_request::Request::Open(open),
                            None => v1::replication_stream_request::Request::Acknowledgement(
                                v1::ReplicationAcknowledgement {
                                    acknowledged: Some(acknowledgements.recv().await?),
                                },
                            ),
                        };
                        let request = v1::ReplicationStreamRequest {
                            request: Some(request),
                        };
                        Some((request, (None, acknowledgements)))
                    },
                );
                let mut request = tonic::Request::new(requests);
                let mut credential: tonic::metadata::MetadataValue<_> =
                    format!("Bearer {token}").parse().expect("credential");
                credential.set_sensitive(true);
                request.metadata_mut().insert("authorization", credential);
                request.metadata_mut().insert(
                    riffdb_proto::DATABASE_METADATA_KEY,
                    "default".parse().expect("database"),
                );
                if let Ok(response) = ReplicationServiceClient::new(channel.clone())
                    .max_decoding_message_size(64 * 1024 * 1024)
                    .stream_changelog(request)
                    .await
                {
                    let mut stream = response.into_inner();
                    while let Ok(Some(response)) = stream.message().await {
                        assert_eq!(response.replication_protocol, 3, "protocol revision 3");
                        if let Some(v1::stream_changelog_response::Item::CutoverHeld(attempt)) =
                            &response.item
                        {
                            held.lock().expect("held notices").push(attempt.clone());
                        }
                        if let Some(v1::stream_changelog_response::Item::Frame(bytes)) =
                            response.item
                        {
                            // Proposed `C` frames carry `source_head == None` (`ADR-0380`
                            // decision 8) and are not committed changelog frames; a
                            // scripted follower only advances committed history on
                            // committed frames.
                            if response.source_head.is_none() {
                                continue;
                            }
                            let frame = ChangelogFrameV3::decode(&bytes).expect("frame");
                            let tail = {
                                let mut state = history.lock().expect("history");
                                for receipt in frame.receipts() {
                                    // Another open of this follower may have
                                    // applied it already.
                                    if let Ok(next) = state.advance(receipt) {
                                        *state = next;
                                    }
                                }
                                state.tail()
                            };
                            // A single open acknowledges only at its open.
                            if !once {
                                let _ = acknowledge.send(position(tail));
                            }
                        }
                    }
                }
                if once {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        OpenStream { reader }
    }

    /// The follower's applied history.
    fn state(&self) -> ChangelogHistoryStateV3 {
        *self.history.lock().expect("history")
    }
}

pub(super) struct QuorumProposal {
    pub(super) fixture: ClusterFixture,
    pub(super) barrier_dir: PathBuf,
    pub(super) primary: ChildProcessController,
    pub(super) client: RiffDbClient,
    pub(super) app_meta: CallMetadata,
    pub(super) operation_id: ContractMigrationOperationId,
    pub(super) follower: ScriptedFollower,
    /// A fence capability, the registered follower's target and its
    /// registration generation, for `FenceReplicationPrimary`.
    fence: (CallMetadata, v1::ReplicationFollowerTarget, u64),
}

impl QuorumProposal {
    async fn start(label: &str, seed: u8, park_at: &[&str]) -> Self {
        Self::start_profile(label, seed, park_at, false).await
    }

    /// As [`Self::start`], with the primary under the Hardened commit
    /// profile when `hardened`.
    async fn start_profile(label: &str, seed: u8, park_at: &[&str], hardened: bool) -> Self {
        Self::start_profile_with_env(label, seed, park_at, hardened, &[]).await
    }

    /// As [`Self::start_profile`], with the primary's cutover fixture given
    /// `env` as well.
    pub(super) async fn start_profile_with_env(
        label: &str,
        seed: u8,
        park_at: &[&str],
        hardened: bool,
        env: &[(&str, &str)],
    ) -> Self {
        let fixture = ClusterFixture::new(label);
        if hardened {
            let document = fs::read_to_string(fixture.config("primary")).expect("read config");
            assert!(document.starts_with("[server]\n"));
            fs::write(
                fixture.config("primary"),
                document.replacen(
                    "[server]\n",
                    "[server]\nredb_commit_profile = \"hardened\"\n",
                    1,
                ),
            )
            .expect("write config");
        }
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (lineage, admin_meta) = fixture.seed_primary_bootstrap();

        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let migration = compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle)
            .expect("compile migration");
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
            ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
            migration,
        )
        .expect("plan");

        let mut primary = fixture.start("primary", None);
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
        let token = fixture
            .create_replication_capability(&mut client, &admin_meta)
            .await;
        let target = v1::ReplicationFollowerTarget {
            database_id: lineage.database_id().as_bytes().to_vec(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            hold_id: FOLLOWER.to_vec(),
        };
        let fence_meta =
            super::promotion_mid_backfill::create_fence_capability(&mut client, &admin_meta).await;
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
        // A real follower bootstraps the hold and catches up; the scripted
        // follower then speaks for it.
        fixture.configure_follower(lineage, &token);
        let mut follower = fixture.start("follower", Some("follower"));
        let mut follower_client = fixture.client("follower").await;
        // A row written once the follower serves arrives over its attached
        // stream, so the hold is attached, not only bootstrapped.
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        let mut streamed = false;
        loop {
            let id = if streamed { ROWS + 1 } else { ROWS };
            if read_row_i64_fields(&mut follower_client, &app_meta, id, &[2]).await
                == Some(vec![(id * 3) as i64])
            {
                if streamed {
                    break;
                }
                streamed = true;
                exec_save_row(
                    &mut client,
                    &app_meta,
                    Some(1),
                    ROWS + 1,
                    ((ROWS + 1) * 3) as i64,
                )
                .await;
                continue;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the follower never caught up"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(follower_client);
        fixture.stop(&mut follower);
        drop(client);
        fixture.stop(&mut primary);

        // The scripted follower has applied everything so far.
        let history = open_primary_ports(&fixture.database("primary"))
            .published_changelog_snapshot_v3()
            .expect("v3")
            .authoritative_state_v3()
            .expect("state")
            .history();
        let mut document = fs::read_to_string(fixture.config("primary")).expect("read config");
        document.push_str(&format!(
            "\n[server.replication]\ncommit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\n"
        ));
        fs::write(fixture.config("primary"), document).expect("write config");

        let park = park_at.join(",");
        let mut envs = vec![("RIFFDB_CUTOVER_PARK_AT", park.as_str())];
        envs.extend_from_slice(env);
        let primary = fixture.start_cutover_fixture(&barrier_dir, &envs);
        let mut client = fixture.client("primary").await;
        let follower = ScriptedFollower::connect(&fixture, token, history).await;
        let operation_id = operation_id(seed.wrapping_add(1));
        match client
            .apply_contract_migration(
                v1::ApplyContractMigrationRequest {
                    request_id: next_request_id(),
                    operation_id: operation_id.as_bytes().to_vec(),
                    candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                    migration_bundle: plan.canonical_migration_bundle().to_vec(),
                    confirmation:
                        v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
                    confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                    offline: false,
                },
                &app_meta,
            )
            .await
        {
            Ok(accepted) => assert_eq!(
                accepted.disposition,
                v1::ContractMigrationStartDisposition::Accepted as i32
            ),
            // No follower acknowledged the start inside the quorum timeout:
            // the documented answer; the Prepare is committed locally.
            Err(error) => assert_eq!(
                error.public_error().map(|public| public.kind()),
                Some(PublicErrorKind::OutcomeUnknown),
                "{error:?}"
            ),
        }
        Self {
            fixture,
            barrier_dir,
            primary,
            client,
            app_meta,
            operation_id,
            follower,
            fence: (fence_meta, target, registered.registration_generation),
        }
    }

    /// The operation's directory beside the running primary's backups; the
    /// daemon holds the maintenance storage, so its files are read directly.
    fn operation_directory(&self) -> PathBuf {
        let name = self.operation_id.to_string();
        let mut pending = vec![self.fixture.root.path().to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(&directory).expect("read directory").flatten() {
                let path = entry.path();
                if entry.file_type().expect("file type").is_dir() {
                    if entry.file_name().to_str() == Some(name.as_str()) {
                        return path;
                    }
                    pending.push(path);
                }
            }
        }
        panic!("no directory for the operation");
    }

    pub(super) fn receipt(&self) -> OnlineContractMigrationReceiptV1 {
        OnlineContractMigrationReceiptV1::decode_canonical(
            &fs::read(self.operation_directory().join("online-receipt-v1"))
                .expect("read the receipt"),
        )
        .expect("decode the receipt")
    }

    /// The durable proposal: its attempt, `P` and `C`, from the sidecar.
    pub(super) fn proposal(&self) -> (v1::CutoverAttempt, ChangelogHistoryPointV3) {
        let path = self.operation_directory().join("online-proposal-v1");
        let sidecar = OnlineMigrationProposalSidecarV1::decode_recovering(
            &fs::read(path).expect("read the proposal sidecar"),
        )
        .expect("decode the proposal sidecar")
        .sidecar;
        let cutover = sidecar.cutover().position();
        (
            v1::CutoverAttempt {
                operation_id: self.operation_id.as_bytes().to_vec(),
                attempt: sidecar.attempt().get(),
                cutover_sequence: cutover.sequence().get(),
                cutover_history_hash: cutover.history_hash().to_vec(),
            },
            sidecar.cutover().predecessor(),
        )
    }

    /// Waits for `reached.<edge>` and consumes it, so the next one is new.
    async fn take_edge(&self, edge: &str) {
        let name = format!("reached.{edge}");
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        while !self.barrier_dir.join(&name).exists() {
            if std::time::Instant::now() > deadline {
                let markers: Vec<_> = fs::read_dir(&self.barrier_dir)
                    .expect("read barriers")
                    .flatten()
                    .map(|entry| entry.file_name())
                    .collect();
                let receipt = self.receipt();
                panic!(
                    "{edge} never reached: markers {markers:?}, phase {:?}, attempts {}",
                    receipt.current_phase(),
                    receipt.proposal_attempts()
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fs::remove_file(self.barrier_dir.join(name)).expect("consume the edge marker");
    }

    /// Releases the parked edge `entry` (`Edge` or `Edge@n`).
    pub(super) fn release(&self, entry: &str) {
        release_barrier_file(&self.barrier_dir, &format!("release.{entry}"));
    }

    /// Waits until the follower has applied every frame through `point`. A
    /// follower past `P` means a transaction committed after `P` while the
    /// attempt was proposed, which ends the attempt (`ADR-0380` decision 1).
    pub(super) async fn wait_follower_at(&self, point: ChangelogHistoryPointV3) {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let tail = self.follower.tail();
            if tail == point {
                return;
            }
            assert!(
                tail.sequence() <= point.sequence(),
                "the follower passed P: a transaction committed after P while proposed \
                 (tail sequence {}, P sequence {})",
                tail.sequence().get(),
                point.sequence().get()
            );
            assert!(
                std::time::Instant::now() < deadline,
                "the follower never reached P: tail sequence {}, P sequence {}",
                tail.sequence().get(),
                point.sequence().get()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits for the barrier marker `name` (`reached.<edge>` or
    /// `parked.<entry>`) without consuming it.
    pub(super) async fn wait_marker(&self, name: &str) {
        self.wait_any_marker(&[name]).await;
    }

    /// Waits until one of `names` exists and returns it.
    async fn wait_any_marker<'a>(&self, names: &[&'a str]) -> &'a str {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            if let Some(name) = names
                .iter()
                .find(|name| self.barrier_dir.join(name).exists())
            {
                return name;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "none of {names:?} was reached: phase {:?}",
                self.receipt().current_phase()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits until the stage has converged on the predecessor's tail.
    async fn wait_converged(&self) {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let receipt = self.receipt();
            if receipt.current_phase() == OnlineMigrationPhaseV1::CatchingUp
                && receipt.lag_commits() == 0
            {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the stage never converged: {:?}",
                receipt.current_phase()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

// A quorum primary proposes only once its follower reports the stage ready,
// and withdraws an attempt not prepared by its deadline and one the follower
// refused, then proposes again; it serves the predecessor throughout. The
// next attempt, prepared at P, is held: the primary activates it, sends the
// held notice on the open stream, swaps and serves the successor, and the
// stream audits admitted while it was proposed commit after C, once each.
// req: CQA-003, CQA-005, CQA-006, CQA-007, MIG-022, MIG-023, MIG-024, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_primary_proposes_on_readiness_and_withdraws_unprepared_and_refused_attempts() {
    // Each proposal parks once it is durable, so the test reads it before
    // its deadline starts.
    let mut cluster = QuorumProposal::start(
        "quorum-proposal",
        0x91,
        &[
            "ProposalDurable@1",
            "ProposalDurable@2",
            "ProposalDurable@3",
            "ActivatingDurable",
        ],
    )
    .await;
    let operation = cluster.operation_id;

    // Attached without a readiness report: the converged stage is not
    // proposed.
    let unready = cluster.follower.open(Reports::default());
    cluster.wait_converged().await;
    assert!(
        !cluster.barrier_dir.join("reached.ProposalDurable").exists(),
        "no proposal before a follower reports its stage ready"
    );
    assert_eq!(cluster.receipt().proposal_attempts(), 0);
    drop(unready);

    // Ready but never prepared: withdrawn at the deadline.
    let ready = Reports {
        stage_ready: Some(operation),
        ..Reports::default()
    };
    let readiness = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    let (first, _) = cluster.proposal();
    assert_eq!(first.attempt, 1);
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        1,
        "a proposed cutover is not served"
    );
    cluster.release("ProposalDurable@1");
    cluster.take_edge("WithdrawalCommitted").await;
    let receipt = cluster.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Deadline)
    );

    // Refused by the follower: its next open, ready, refuses the next
    // attempt, which is withdrawn as soon as it is proposed.
    drop(readiness);
    let refusal = cluster.follower.open(Reports {
        refused: Some(v1::CutoverPrepareRefusal {
            operation_id: operation.as_bytes().to_vec(),
            attempt: 2,
            refusal_class: v1::CutoverPrepareRefusalClass::TrialFailed as i32,
        }),
        ..ready.clone()
    });
    cluster.take_edge("ProposalDurable").await;
    let (second, _) = cluster.proposal();
    assert_eq!(second.attempt, 2);
    cluster.release("ProposalDurable@2");
    cluster.take_edge("WithdrawalCommitted").await;
    assert_eq!(
        cluster.receipt().last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::PrepareRefused)
    );
    drop(refusal);

    // The next attempt is proposed once the follower is ready again; a
    // follower renews readiness on every open, as a real one reconnects.
    let renewed = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    let (third, predecessor) = cluster.proposal();
    assert_eq!(third.attempt, 3);
    // Status names the proposed phase while the attempt waits.
    let status = cluster.status().await;
    assert_eq!(
        status.online_phase,
        v1::OnlineContractMigrationPhase::Proposed as i32
    );
    assert_eq!(status.proposal_attempts, 3);
    assert_eq!(
        status.last_withdrawal,
        v1::OnlineContractMigrationWithdrawal::PrepareRefused as i32
    );
    assert_eq!(
        (
            status.followers_stage_ready,
            status.followers_prepared,
            status.followers_required
        ),
        (1, 0, 1),
        "one ready follower, none prepared, one required"
    );
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        1,
        "nothing is served under the successor before the quorum prepared it"
    );

    // The follower applies every frame through P, then opens again reporting
    // the attempt prepared. Its open is audited while the proposal is open:
    // the audit is written ahead into the sidecar instead of committing
    // after P, so the attempt is held.
    cluster.wait_follower_at(predecessor).await;
    drop(renewed);
    let prepared = cluster.follower.open(Reports {
        prepared: Some(third.clone()),
        ..ready.clone()
    });
    cluster.release("ProposalDurable@3");
    cluster.take_edge("ActivatingDurable").await;
    assert_eq!(
        cluster.receipt().current_phase(),
        OnlineMigrationPhaseV1::Activating
    );
    let status = cluster.status().await;
    assert_eq!(
        status.online_phase,
        v1::OnlineContractMigrationPhase::Activating as i32
    );
    assert_eq!(
        (status.followers_prepared, status.followers_required),
        (1, 1),
        "the follower prepared the held attempt"
    );
    let intents = OnlineMigrationProposalSidecarV1::decode_recovering(
        &fs::read(cluster.operation_directory().join("online-proposal-v1"))
            .expect("read the proposal sidecar"),
    )
    .expect("decode the proposal sidecar")
    .sidecar
    .intents()
    .to_vec();
    assert!(
        intents.iter().any(|intent| {
            intent.intent().operation() == riffdb_types::ServiceOperationV1::StreamChangelog
                && intent.intent().phase() == riffdb_types::ServiceAuditPhaseV1::Started
        }),
        "the prepared open's audit was written ahead: {intents:?}"
    );
    assert!(
        cluster.follower.held().is_empty(),
        "no held notice before Activating is durable"
    );
    cluster.release("ActivatingDurable");

    // The open stream receives the held notice for exactly this attempt,
    // and the primary swaps and serves the successor.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.follower.held().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "no held notice on the open stream: phase {:?}",
            cluster.receipt().current_phase()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(cluster.follower.held()[0], third);
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.receipt().current_phase() != OnlineMigrationPhaseV1::Complete {
        assert!(
            std::time::Instant::now() < deadline,
            "the activated cutover never completed: {:?}",
            cluster.receipt().current_phase()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        2,
        "the held cutover is served"
    );
    assert!(
        !cluster
            .operation_directory()
            .join("online-proposal-v1")
            .exists(),
        "the intents were drained on the successor"
    );
    drop(prepared);
    cluster.fixture.stop(&mut cluster.primary);

    // Every intent committed on the successor, after C, exactly once: the
    // store already holds each identity, so appending it again records
    // nothing.
    use riffdb_storage_api::ServiceAuditAppendRepository as _;
    let mut ports = open_primary_ports(&cluster.fixture.database("primary"));
    for intent in &intents {
        assert!(
            !matches!(
                ports.append_service_audit(intent.intent()).expect("append"),
                riffdb_storage_api::ServiceAuditAppendResult::Appended(_)
            ),
            "intent {:?} was committed on the successor",
            intent.identity()
        );
    }
}

impl QuorumProposal {
    /// The intents the operation's sidecar holds now.
    fn intents(&self) -> Vec<riffdb_storage_api::ProposalAuditIntentV1> {
        fs::read(self.operation_directory().join("online-proposal-v1"))
            .ok()
            .and_then(|bytes| OnlineMigrationProposalSidecarV1::decode_recovering(&bytes).ok())
            .map(|decoded| decoded.sidecar.intents().to_vec())
            .unwrap_or_default()
    }

    /// Waits until the sidecar holds a written-ahead open of the follower.
    async fn wait_for_written_ahead_open(&self) -> Vec<riffdb_storage_api::ProposalAuditIntentV1> {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let intents = self.intents();
            if intents.iter().any(|intent| {
                intent.intent().operation() == riffdb_types::ServiceOperationV1::StreamChangelog
                    && intent.intent().phase() == riffdb_types::ServiceAuditPhaseV1::Succeeded
            }) {
                return intents;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no stream open was written ahead"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The operation as `GetContractMigrationOperation` reports it.
    async fn status(&mut self) -> v1::ContractMigrationOperation {
        let response = self
            .client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: next_request_id(),
                    operation_id: self.operation_id.as_bytes().to_vec(),
                },
                &self.app_meta,
            )
            .await
            .expect("GetContractMigrationOperation answers while proposed");
        let Some(v1::get_contract_migration_operation_response::Result::Found(operation)) =
            response.result
        else {
            panic!("the proposed migration is observable");
        };
        operation
    }

    /// Restarts the killed primary with no parked edge.
    async fn restart(&mut self) {
        self.primary = self.fixture.start_cutover_fixture(&self.barrier_dir, &[]);
        self.client = self.fixture.client("primary").await;
    }

    /// Stops the primary and proves every intent committed exactly once: the
    /// store already holds each identity, so appending it again records
    /// nothing.
    fn stop_and_assert_committed(&mut self, intents: &[riffdb_storage_api::ProposalAuditIntentV1]) {
        use riffdb_storage_api::ServiceAuditAppendRepository as _;
        self.fixture.stop(&mut self.primary);
        let mut ports = open_primary_ports(&self.fixture.database("primary"));
        for intent in intents {
            assert!(
                !matches!(
                    ports.append_service_audit(intent.intent()).expect("append"),
                    riffdb_storage_api::ServiceAuditAppendResult::Appended(_)
                ),
                "intent {:?} was committed",
                intent.identity()
            );
        }
    }
}

// A primary killed after its withdrawal committed and before the attempt's
// written-ahead intents did restarts with the receipt catching up and the
// intents still in the sidecar: start-up commits them once each, so the next
// proposal is not refused over them (`ADR-0380` decisions 6 and 12).
// req: CQA-005, CQA-006, CQA-008
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_killed_between_its_withdrawal_and_the_intents_commits_them_at_restart() {
    let mut cluster = QuorumProposal::start(
        "quorum-audit-withdrawn",
        0xc1,
        &["ProposalDurable@1", "WithdrawalBeforeIntents"],
    )
    .await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    let readiness = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    let reopened = cluster.follower.open(ready);
    let intents = cluster.wait_for_written_ahead_open().await;
    // Unprepared, the attempt is withdrawn at its deadline.
    cluster.release("ProposalDurable@1");
    cluster.take_edge("WithdrawalBeforeIntents").await;
    drop(readiness);
    drop(reopened);
    let _ = cluster
        .primary
        .kill(RPC_TIMEOUT)
        .expect("kill between the withdrawal and the intents");
    let receipt = cluster.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Deadline)
    );
    let intents_at_kill = cluster.intents();
    assert!(intents_at_kill.len() >= intents.len());

    cluster.restart().await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !cluster.intents().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "start-up never committed the withdrawn attempt's intents"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cluster.stop_and_assert_committed(&intents_at_kill);
}

// A primary killed while Proposed, with a stream open written ahead into its
// sidecar, restarts past P, withdraws the attempt and commits the intent once
// after the withdrawal record.
// req: CQA-006, CQA-008, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_killed_while_proposed_commits_its_written_ahead_audits_after_the_withdrawal() {
    let mut cluster =
        QuorumProposal::start("quorum-audit-proposed", 0xa1, &["ProposalWaitEnded"]).await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    let readiness = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    // A second open while the attempt waits: its audit is written ahead.
    let reopened = cluster.follower.open(ready);
    let intents = cluster.wait_for_written_ahead_open().await;
    cluster.take_edge("ProposalWaitEnded").await;
    assert_eq!(
        cluster.receipt().current_phase(),
        OnlineMigrationPhaseV1::Proposed
    );
    drop(readiness);
    drop(reopened);
    let _ = cluster
        .primary
        .kill(RPC_TIMEOUT)
        .expect("kill while proposed");
    let intents_at_kill = cluster.intents();
    assert!(intents_at_kill.len() >= intents.len());

    cluster.restart().await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    // Start-up reconciles after readiness: the withdrawal commits, then the
    // intents, then the sidecar goes.
    while cluster.receipt().current_phase() == OnlineMigrationPhaseV1::Proposed
        || !cluster.intents().is_empty()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the restart never withdrew the attempt and drained its intents"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let receipt = cluster.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Restart)
    );
    assert!(
        cluster.intents().is_empty(),
        "the restart drained the sidecar"
    );
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        1
    );
    cluster.stop_and_assert_committed(&intents_at_kill);
}

// A primary killed after Activating is durable, with a stream open written
// ahead into its sidecar, restarts on the successor and commits the intent
// once after C.
// req: CQA-006, CQA-008, MIG-022, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_killed_while_activating_commits_its_written_ahead_audits_after_c() {
    let mut cluster = QuorumProposal::start(
        "quorum-audit-activating",
        0xb1,
        &["ProposalDurable@1", "ActivatingDurable"],
    )
    .await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    let readiness = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    let (attempt, predecessor) = cluster.proposal();
    cluster.wait_follower_at(predecessor).await;
    drop(readiness);
    let prepared = cluster.follower.open(Reports {
        prepared: Some(attempt),
        ..ready
    });
    cluster.release("ProposalDurable@1");
    cluster.take_edge("ActivatingDurable").await;
    let intents = cluster.wait_for_written_ahead_open().await;
    drop(prepared);
    let _ = cluster
        .primary
        .kill(RPC_TIMEOUT)
        .expect("kill while activating");
    assert_eq!(
        cluster.receipt().current_phase(),
        OnlineMigrationPhaseV1::Activating
    );
    let intents_at_kill = cluster.intents();
    assert!(intents_at_kill.len() >= intents.len());

    cluster.restart().await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.receipt().current_phase() != OnlineMigrationPhaseV1::Complete {
        assert!(
            std::time::Instant::now() < deadline,
            "the activated cutover never completed after the restart: {:?}",
            cluster.receipt().current_phase()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        2
    );
    assert!(
        cluster.intents().is_empty(),
        "the successor drained the sidecar"
    );
    cluster.stop_and_assert_committed(&intents_at_kill);
}

// A registered follower's open admitted to advance its hold row before a
// proposal freezes the hold rows must commit that row before `P` is read, or
// be refused: a hold row committed after `P` ends the attempt, and the
// follower can never stand at `P` to prepare it (`ADR-0380` decisions 1, 5
// and 8). The second open's acknowledgement is parked between its admission
// and its commit until the primary has begun the proposal.
//
// The primary runs Hardened, where an acknowledged point persists through
// the lazy hold write, ADR-0296's closed acknowledgement operation with its
// own hold receipt (`ADR-0413` Amendment 1 decision 3): that write is the
// admitted acknowledgement parked here. Under Standard the hold persists
// only in a transaction that materializes the journal, and an offer taken
// before the freeze is shown to commit before the drain returns by
// `a_carrying_commit_during_an_open_proposal_carries_no_hold_advance`
// (Amendment 2 decision 2).
// req: CQA-005, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledgement_admitted_before_the_freeze_commits_before_p() {
    let mut cluster = QuorumProposal::start_profile(
        "quorum-ack-freeze",
        0xd1,
        &["AcknowledgementAdmitted@2", "ProposalDurable@1"],
        true,
    )
    .await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    // The first open, not ready, acknowledges the follower's tail. An
    // application write then reaches the follower, so its next open has a
    // position beyond hold receipts to acknowledge, which commits a hold row.
    let acknowledged = cluster.follower.state();
    let attached = cluster.follower.open_once(Reports::default());
    let before = cluster.follower.tail();
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.follower.tail() == before {
        assert!(
            std::time::Instant::now() < deadline,
            "the first open's hold row never arrived"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = cluster.follower.tail();
    // Under quorum acknowledgement the write commits locally and, with no
    // follower acknowledging it in time, answers the documented
    // OutcomeUnknown.
    if let Err(error) = cluster
        .client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveRow".into(),
                expected_contract_version: Some(1),
                input: Some(record_val(vec![
                    ("idempotency_key", str_val("ack-freeze-row")),
                    ("id", u64_val(ROWS + 2)),
                    ("value", i64_val(((ROWS + 2) * 3) as i64)),
                ])),
            },
            &cluster.app_meta,
        )
        .await
    {
        assert_eq!(
            error.public_error().map(|public| public.kind()),
            Some(PublicErrorKind::OutcomeUnknown),
            "{error:?}"
        );
    }
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.follower.tail().sequence().get() < before.sequence().get() + 1
        || cluster.follower.tail().frontier().application() == before.frontier().application()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the application write never reached the follower"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let second = cluster.follower.open(Reports::default());
    cluster
        .wait_marker("parked.AcknowledgementAdmitted@2")
        .await;
    // A third connection, still at the acknowledged position, reports the
    // stage ready without a new hold row. The stage converges and the
    // primary begins the proposal while the second open's acknowledgement
    // has not committed.
    let readiness = cluster.follower.open_once_at(acknowledged, ready.clone());
    cluster
        .wait_any_marker(&[
            "parked.ProposalDurable@1",
            "reached.FreezeDrainingAcknowledgements",
        ])
        .await;
    cluster.release("AcknowledgementAdmitted@2");
    cluster.wait_marker("parked.ProposalDurable@1").await;
    let (attempt, predecessor) = cluster.proposal();
    // Nothing committed after P: the follower stands exactly at P.
    cluster.wait_follower_at(predecessor).await;
    drop(readiness);
    drop(second);
    drop(attached);
    let prepared = cluster.follower.open(Reports {
        prepared: Some(attempt),
        ..ready
    });
    cluster.release("ProposalDurable@1");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.receipt().current_phase() != OnlineMigrationPhaseV1::Complete {
        assert!(
            std::time::Instant::now() < deadline,
            "the held attempt never completed: {:?}, last withdrawal {:?}",
            cluster.receipt().current_phase(),
            cluster.receipt().last_withdrawal()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let receipt = cluster.receipt();
    assert_eq!(receipt.proposal_attempts(), 1, "the first attempt was held");
    assert_eq!(receipt.last_withdrawal(), None);
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        2
    );
    drop(prepared);
    cluster.fixture.stop(&mut cluster.primary);
}

// A primary fence committed while a quorum proposal is open leaves a store
// that refuses the withdrawal. The attempt then ends where it stands, as on a
// locally acknowledging primary: the daemon keeps serving, the parked write
// is answered by the fenced predecessor with a typed error, and nothing
// activates.
// req: MIG-022, MIG-023, CQA-004
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_while_a_quorum_proposal_is_open_ends_the_attempt_and_keeps_serving() {
    let mut cluster = QuorumProposal::start("quorum-fence", 0xb1, &["ProposalDurable@1"]).await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    let _readiness = cluster.follower.open(ready);
    cluster.take_edge("ProposalDurable").await;
    let (fence_meta, target, registration_generation) = cluster.fence.clone();
    let fenced = tokio::time::timeout(
        Duration::from_secs(10),
        cluster.client.fence_replication_primary(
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
    .expect("the fence is a control the open proposal admits");
    match fenced {
        Ok(response) => assert!(
            matches!(
                response.result,
                Some(v1::fence_replication_primary_response::Result::Receipt(_))
            ),
            "{response:?}"
        ),
        // Committed locally, unacknowledged inside the quorum timeout.
        Err(error) => assert_eq!(
            error.public_error().map(|public| public.kind()),
            Some(PublicErrorKind::OutcomeUnknown),
            "{error:?}"
        ),
    }
    let parked_write = {
        let mut client = cluster.client.clone();
        let meta = cluster.app_meta.clone();
        tokio::spawn(async move {
            client
                .execute(
                    v1::ExecuteCommandRequest {
                        request_id: next_request_id(),
                        command_name: "SaveRow".into(),
                        expected_contract_version: Some(1),
                        input: Some(record_val(vec![
                            ("idempotency_key", str_val("parked-behind-the-fence")),
                            ("id", u64_val(ROWS + 2)),
                            ("value", i64_val(1)),
                        ])),
                    },
                    &meta,
                )
                .await
        })
    };
    // The proposal reaches its deadline unprepared.
    cluster.release("ProposalDurable@1");
    let answered = tokio::time::timeout(Duration::from_secs(15), parked_write)
        .await
        .expect("the parked write is answered")
        .expect("the write task");
    let error = answered.expect_err("the fenced predecessor refuses the parked write");
    assert!(error.public_error().is_some(), "a typed answer: {error:?}");
    assert!(
        !cluster
            .barrier_dir
            .join("reached.ActivatingDurable")
            .exists(),
        "a fenced attempt never activates"
    );
    // The daemon is still up and answers status and reads.
    let status = cluster.status().await;
    assert_eq!(
        status.operation_id,
        cluster.operation_id.as_bytes().to_vec()
    );
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        1
    );
    let _ = cluster
        .primary
        .kill(RPC_TIMEOUT)
        .expect("the daemon is still running");
    let receipt = cluster.receipt();
    assert_eq!(receipt.proposal_attempts(), 1);
    assert_eq!(
        receipt.current_phase(),
        OnlineMigrationPhaseV1::Proposed,
        "a fenced primary commits no withdrawal"
    );
    // ADR-0380 Amendment 1: the fence passed the Proposed backstops, and the
    // attempt it ended took both off.
    assert_eq!(
        std::fs::read_to_string(cluster.barrier_dir.join("backstops.proposed"))
            .expect("the proposal reported its backstops"),
        "store=true coordinator=true"
    );
    assert_eq!(
        std::fs::read_to_string(cluster.barrier_dir.join("backstops.withdrawn"))
            .expect("the ended attempt reported its backstops"),
        "store=false coordinator=false"
    );
}

/// The attributions a restart may commit after `P` before its withdrawal:
/// only the store's own activation, clean close and start-up checkpoint
/// (`ADR-0380` decisions 12 and 16).
fn activation_only(attribution: riffdb_storage_api::ChangelogAttributionV3) -> bool {
    use riffdb_storage_api::ChangelogAttributionV3 as Attribution;
    matches!(
        attribution,
        Attribution::DirtyActivation
            | Attribution::CleanClose
            | Attribution::ValidatedPrefixCheckpoint
    )
}

impl QuorumProposal {
    /// Configures a columnar projection over `Row` the daemon has never
    /// built: its next start registers its control and runs its first pass,
    /// both authoritative `ColumnarProjectionControl` transactions.
    fn configure_unbuilt_columnar_projection(&self) {
        let mut document = fs::read_to_string(self.fixture.config("primary")).expect("read config");
        document.push_str(
            "\n[[projections]]\nname = \"row_values\"\nentity = \"Row\"\nprojected_fields = [\"value\"]\norg_scope_field = \"value\"\n",
        );
        fs::write(self.fixture.config("primary"), document).expect("write config");
    }

    /// Kills the primary while its attempt is `Proposed`, with a stream open
    /// written ahead into the sidecar, and returns `P` and the intents.
    async fn kill_while_proposed(
        &mut self,
    ) -> (
        ChangelogHistoryPointV3,
        Vec<riffdb_storage_api::ProposalAuditIntentV1>,
    ) {
        let ready = Reports {
            stage_ready: Some(self.operation_id),
            ..Reports::default()
        };
        let readiness = self.follower.open(ready.clone());
        self.take_edge("ProposalDurable").await;
        let (_, predecessor) = self.proposal();
        let reopened = self.follower.open(ready);
        let _ = self.wait_for_written_ahead_open().await;
        self.take_edge("ProposalWaitEnded").await;
        assert_eq!(
            self.receipt().current_phase(),
            OnlineMigrationPhaseV1::Proposed
        );
        drop(readiness);
        drop(reopened);
        let _ = self.primary.kill(RPC_TIMEOUT).expect("kill while proposed");
        (predecessor, self.intents())
    }

    /// The attribution of every transaction after `from`, read off the
    /// stopped primary's store.
    fn attributions_after(
        &self,
        from: ChangelogHistoryPointV3,
    ) -> Vec<riffdb_storage_api::ChangelogAttributionV3> {
        let ports = open_primary_ports(&self.fixture.database("primary"));
        let snapshot = ports.published_changelog_snapshot_v3().expect("v3");
        let lineage = snapshot
            .authoritative_state_v3()
            .expect("state")
            .history()
            .lineage();
        let mut cursor = snapshot
            .changelog_receipts_v3(lineage, from)
            .expect("receipts after P");
        let mut attributions = Vec::new();
        while let Some(receipt) = cursor.next_receipt().expect("next receipt") {
            assert!(attributions.len() < 4_096, "bounded read");
            attributions.push(receipt.attribution());
        }
        attributions
    }
}

// A primary killed while Proposed restarts with a columnar projection whose
// control registration and first pass commit at start-up. The withdrawal is
// still the first transaction after the store's own activation: no writer of
// the restarted generation commits between `P` and the withdrawal
// (`ADR-0380` decisions 1, 12 and 16).
// req: CQA-005, CQA-008, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_while_proposed_withdraws_before_any_writer_lane_commits() {
    use riffdb_storage_api::ChangelogAttributionV3 as Attribution;
    let mut cluster =
        QuorumProposal::start("quorum-restart-lanes", 0xe1, &["ProposalWaitEnded"]).await;
    let (predecessor, intents) = cluster.kill_while_proposed().await;
    cluster.configure_unbuilt_columnar_projection();

    cluster.restart().await;
    cluster.wait_withdrawn_and_drained().await;
    assert_eq!(
        cluster.receipt().last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Restart)
    );
    cluster.stop_and_assert_committed(&intents);
    let attributions = cluster.attributions_after(predecessor);
    let withdrawal = attributions
        .iter()
        .position(|attribution| *attribution == Attribution::ContractMigrationBatch)
        .unwrap_or_else(|| panic!("no withdrawal after P: {attributions:?}"));
    assert!(
        attributions[..withdrawal]
            .iter()
            .all(|attribution| activation_only(*attribution)),
        "only the store's activation precedes the withdrawal: {attributions:?}"
    );
    assert!(
        attributions[withdrawal..].contains(&Attribution::ColumnarProjectionControl),
        "the columnar lane committed at the restart, after the withdrawal: {attributions:?}"
    );
}

// A start-up whose withdrawal is refused fails retryably before any writer
// exists: nothing but the store's activation commits after `P`, the receipt
// stays `Proposed` with its intents, and the next start withdraws the attempt
// (`ADR-0380` decisions 12 and 16).
// req: CQA-005, CQA-008, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_startup_withdrawal_fails_start_up_before_any_writer_commits() {
    use riffdb_storage_api::ChangelogAttributionV3 as Attribution;
    let mut cluster =
        QuorumProposal::start("quorum-restart-refused", 0xe5, &["ProposalWaitEnded"]).await;
    let (predecessor, intents) = cluster.kill_while_proposed().await;
    cluster.configure_unbuilt_columnar_projection();

    let mut refused = cluster.fixture.spawn_cutover_fixture(
        &cluster.barrier_dir,
        &[("RIFFDB_TEST_REFUSE_STARTUP_WITHDRAWAL", "1")],
    );
    let exit = refused
        .wait_for_exit(STARTUP_TIMEOUT)
        .expect("a refused start-up withdrawal ends start-up");
    assert!(!exit.status.success(), "start-up failed: {exit:?}");
    assert_eq!(
        cluster.receipt().current_phase(),
        OnlineMigrationPhaseV1::Proposed,
        "the refused attempt is still Proposed"
    );
    assert_eq!(cluster.intents(), intents, "the intents are kept");
    let attributions = cluster.attributions_after(predecessor);
    assert!(
        attributions
            .iter()
            .all(|attribution| activation_only(*attribution)),
        "nothing but the store's activation committed after P: {attributions:?}"
    );

    cluster.restart().await;
    cluster.wait_withdrawn_and_drained().await;
    cluster.stop_and_assert_committed(&intents);
    let attributions = cluster.attributions_after(predecessor);
    let withdrawal = attributions
        .iter()
        .position(|attribution| *attribution == Attribution::ContractMigrationBatch)
        .unwrap_or_else(|| panic!("no withdrawal after P: {attributions:?}"));
    assert!(
        attributions[..withdrawal]
            .iter()
            .all(|attribution| activation_only(*attribution)),
        "only activations precede the withdrawal: {attributions:?}"
    );
}

impl QuorumProposal {
    /// Waits until the restarted primary has withdrawn the attempt and
    /// drained its intents.
    async fn wait_withdrawn_and_drained(&self) {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        while self.receipt().current_phase() == OnlineMigrationPhaseV1::Proposed
            || !self.intents().is_empty()
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the restart never withdrew the attempt and drained its intents"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// How many service-audit rows the stopped primary's store holds for
    /// `operation` in `phase`.
    fn service_audit_rows(
        &self,
        operation: riffdb_types::ServiceOperationV1,
        phase: riffdb_types::ServiceAuditPhaseV1,
    ) -> usize {
        use riffdb_storage_api::{
            AdministrationAuditReader as _, AdministrationAuditScan,
            AdministrationAuditScanRequest, StorageScanLimit, StoredAdministrationAuditRecordV1,
        };
        let ports = open_primary_ports(&self.fixture.database("primary"));
        let limit = StorageScanLimit::new(64).expect("scan limit");
        let mut after = None;
        let mut count = 0;
        for _ in 0..1_024 {
            let (records, next) = match ports
                .scan_administration_audit(AdministrationAuditScanRequest::new(after, limit))
                .expect("scan the administration audit")
            {
                AdministrationAuditScan::Page {
                    records,
                    next_after,
                } => (records, Some(next_after)),
                AdministrationAuditScan::ExactEnd { records } => (records, None),
            };
            count += records
                .into_iter()
                .map(|item| item.into_parts().0)
                .filter(|record| {
                    matches!(record,
                        StoredAdministrationAuditRecordV1::Service(service)
                            if service.operation() == operation && service.phase() == phase)
                })
                .count();
            match next {
                Some(next) => after = Some(next),
                None => return count,
            }
        }
        panic!("the administration audit scan did not end");
    }
}

// A fence request refused before its `Started` row performs no fence: while
// a quorum proposal is open its `Denied` row is written ahead into the
// proposal sidecar instead of committing after `P`, so a principal without
// the fence permission cannot end the attempt. The attempt is held and
// activates, and the denial commits once after `C` (`ADR-0380` decision 6
// and Amendment 1).
// req: CQA-004, CQA-006, MIG-023
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_denied_fence_while_proposed_leaves_the_attempt_to_activate() {
    use riffdb_types::{ServiceAuditPhaseV1, ServiceOperationV1};
    let mut cluster =
        QuorumProposal::start("quorum-denied-fence", 0xf1, &["ProposalDurable@1"]).await;
    let ready = Reports {
        stage_ready: Some(cluster.operation_id),
        ..Reports::default()
    };
    let readiness = cluster.follower.open(ready.clone());
    cluster.take_edge("ProposalDurable").await;
    let (attempt, predecessor) = cluster.proposal();

    // The application's principal holds no fence permission.
    let (_, target, registration_generation) = cluster.fence.clone();
    let denied = tokio::time::timeout(
        Duration::from_secs(10),
        cluster.client.fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                target: Some(target),
                registration_generation,
            },
            &cluster.app_meta,
        ),
    )
    .await
    .expect("the denied fence is answered while proposed")
    .expect_err("an unprivileged fence is denied");
    assert_eq!(
        denied.public_error().map(|public| public.kind()),
        Some(PublicErrorKind::AuthorizationDenied),
        "{denied:?}"
    );
    // Nothing committed after P: the follower stands at P and prepares.
    cluster.wait_follower_at(predecessor).await;
    drop(readiness);
    let prepared = cluster.follower.open(Reports {
        prepared: Some(attempt),
        ..ready
    });
    cluster.release("ProposalDurable@1");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while cluster.receipt().current_phase() != OnlineMigrationPhaseV1::Complete {
        assert!(
            std::time::Instant::now() < deadline,
            "the attempt never activated: {:?}, last withdrawal {:?}",
            cluster.receipt().current_phase(),
            cluster.receipt().last_withdrawal()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let receipt = cluster.receipt();
    assert_eq!(
        receipt.proposal_attempts(),
        1,
        "the denied fence ended nothing"
    );
    assert_eq!(receipt.last_withdrawal(), None);
    drop(prepared);
    cluster.fixture.stop(&mut cluster.primary);
    assert_eq!(
        cluster.service_audit_rows(
            ServiceOperationV1::FenceReplicationPrimary,
            ServiceAuditPhaseV1::Denied
        ),
        1,
        "the denial is audited once"
    );
}
