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
const FOLLOWER: [u8; 16] = [1; 16];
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
struct Reports {
    stage_ready: Option<ContractMigrationOperationId>,
    prepared: Option<v1::CutoverAttempt>,
    refused: Option<v1::CutoverPrepareRefusal>,
}

/// A registered follower hold driven by the test over raw gRPC. It follows
/// the frames it receives, as a follower applies them, and opens after the
/// last of them.
struct ScriptedFollower {
    channel: tonic::transport::Channel,
    token: String,
    history: Arc<std::sync::Mutex<ChangelogHistoryStateV3>>,
}

/// One open stream, drained in the background while it is held.
struct OpenStream {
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
        }
    }

    /// Opens the follower's stream with `reports`, again whenever it is
    /// refused or ends, after the last frame received, as a follower
    /// reconnects; each open renews the report. Every frame it applies is
    /// acknowledged on the open stream (`ADR-0413` decision 2), which renews
    /// the report's position.
    fn open(&self, reports: Reports) -> OpenStream {
        let token = self.token.clone();
        let channel = self.channel.clone();
        let history = Arc::clone(&self.history);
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
                    replication_protocol: 2,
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
                        assert_eq!(response.replication_protocol, 2, "protocol revision 2");
                        if let Some(v1::stream_changelog_response::Item::Frame(bytes)) =
                            response.item
                        {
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
                            let _ = acknowledge.send(position(tail));
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        OpenStream { reader }
    }
}

struct QuorumProposal {
    fixture: ClusterFixture,
    barrier_dir: PathBuf,
    primary: ChildProcessController,
    client: RiffDbClient,
    app_meta: CallMetadata,
    operation_id: ContractMigrationOperationId,
    follower: ScriptedFollower,
}

impl QuorumProposal {
    async fn start(label: &str, seed: u8) -> Self {
        let fixture = ClusterFixture::new(label);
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
        let Some(v1::register_follower_response::Result::Receipt(_)) = client
            .register_follower(
                v1::RegisterFollowerRequest {
                    request_id: next_request_id(),
                    target: Some(target),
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

        let primary = fixture.start_cutover_fixture(&barrier_dir, &[]);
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

    fn receipt(&self) -> OnlineContractMigrationReceiptV1 {
        OnlineContractMigrationReceiptV1::decode_canonical(
            &fs::read(self.operation_directory().join("online-receipt-v1"))
                .expect("read the receipt"),
        )
        .expect("decode the receipt")
    }

    /// The durable proposal: its attempt, `P` and `C`, from the sidecar.
    fn proposal(&self) -> (v1::CutoverAttempt, ChangelogHistoryPointV3) {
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
// refused, then proposes again; it serves the predecessor throughout.
// req: CQA-003, CQA-005, MIG-023, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_primary_proposes_on_readiness_and_withdraws_unprepared_and_refused_attempts() {
    let mut cluster = QuorumProposal::start("quorum-proposal", 0x91).await;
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
    let (third, _) = cluster.proposal();
    assert_eq!(third.attempt, 3);
    assert_eq!(
        active_contract_version(&mut cluster.client, &cluster.app_meta).await,
        1,
        "nothing is served under the successor before the quorum prepared it"
    );
    drop(renewed);
    let _ = cluster
        .primary
        .kill(RPC_TIMEOUT)
        .expect("stop the primary with a proposal open");
}
