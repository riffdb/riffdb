//! One follower generation under the shared per-database daemon supervisor.
use super::*;
use crate::config::FollowerSourceConfig;
use crate::replication_bootstrap::{
    BootstrapReceiverJobs, FollowerReceiver, RunningFollowerReceiver,
};
use riffdb_service::{
    ReplicationFailure, ReplicationPhase, ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{ChangelogFrameV3, MAX_CHANGELOG_FRAME_BYTES, MAX_STAGED_COMMANDS};
use riffdb_storage_redb::RedbBootstrapReceiverRepository;
use riffdb_types::DualFrontier;

/// A follower generation belongs to the same per-database daemon owner as a source.
/// Transport admission closes before this value drains the applier and readers.
pub(super) struct RunningFollowerGeneration {
    worker: RunningFollowerReceiver,
    service: crate::process_graph::RunningFollowerService,
    voter_exclusion: Option<Arc<crate::replication_source::VoterExclusionFence>>,
}
impl RunningFollowerGeneration {
    pub(super) fn voter_exclusion(
        &self,
    ) -> Option<Arc<crate::replication_source::VoterExclusionFence>> {
        self.voter_exclusion.clone()
    }
    pub(super) fn is_available(&self) -> bool {
        self.service.is_available()
    }
    pub(super) fn hosted_mcp_dependencies(
        &self,
    ) -> Option<crate::process_graph::HostedMcpDependencies> {
        self.service.hosted_mcp_dependencies()
    }
    pub(super) fn hosted_http_dependencies(&self) -> crate::process_graph::HostedHttpDependencies {
        self.service.hosted_http_dependencies()
    }
    pub(super) fn active_generation_routes(&self) -> crate::hibernation::ActiveGenerationRoutes {
        self.service.active_generation_routes()
    }
    pub(super) async fn shutdown(self) -> Result<(), DaemonError> {
        let worker = self
            .worker
            .shutdown()
            .await
            .map_err(DaemonError::Replication);
        let service = self
            .service
            .shutdown()
            .await
            .map_err(|error| DaemonError::Replication(storage(error)));
        worker.and(service)
    }
}

/// Called only after local promotion and maintenance evidence has been checked.
/// None means a process shutdown signal was received before activation.
#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    config: &ServerConfig,
    database: &DatabaseConfig,
    inputs: StartupValidationInputs,
    keys: ProductionDigestKeys,
    clocks: &ProductionWallClocks,
    activator: riffdb_service::RiffDbServiceActivator,
    lifecycle: Arc<ProductionLifecycleRoute>,
    signal: &mut ProductionShutdownSignal,
    promotion: Arc<crate::promotion_admission::PromotionController>,
    maintenance_storage: crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<Option<RunningFollowerGeneration>, DaemonError> {
    start_inner(
        config,
        database,
        inputs,
        keys,
        clocks,
        activator,
        lifecycle,
        Some(signal),
        promotion,
        maintenance_storage,
    )
    .await
}

/// Online in-place start for a freshly demoted primary attaching to its successor (`ADR-0353`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn start_online(
    config: &ServerConfig,
    database: &DatabaseConfig,
    inputs: StartupValidationInputs,
    keys: ProductionDigestKeys,
    clocks: &ProductionWallClocks,
    activator: riffdb_service::RiffDbServiceActivator,
    lifecycle: Arc<ProductionLifecycleRoute>,
    promotion: Arc<crate::promotion_admission::PromotionController>,
    maintenance_storage: crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<RunningFollowerGeneration, DaemonError> {
    tokio::time::timeout(
        Duration::from_secs(30),
        start_inner(
            config,
            database,
            inputs,
            keys,
            clocks,
            activator,
            lifecycle,
            None,
            promotion,
            maintenance_storage,
        ),
    )
    .await
    .map_err(|_| DaemonError::Replication(ReplicationFailure::Unavailable))?
    .and_then(|opt| opt.ok_or(DaemonError::Replication(ReplicationFailure::Unavailable)))
}

#[allow(clippy::too_many_arguments)]
async fn start_inner(
    config: &ServerConfig,
    database: &DatabaseConfig,
    inputs: StartupValidationInputs,
    keys: ProductionDigestKeys,
    clocks: &ProductionWallClocks,
    activator: riffdb_service::RiffDbServiceActivator,
    lifecycle: Arc<ProductionLifecycleRoute>,
    mut signal: Option<&mut ProductionShutdownSignal>,
    promotion: Arc<crate::promotion_admission::PromotionController>,
    maintenance_storage: crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<Option<RunningFollowerGeneration>, DaemonError> {
    let source = database.follower().ok_or(DaemonError::Config(
        ServerConfigError::InvalidFollowerConfiguration,
    ))?;
    let peer = if let Some(sig) = signal.as_deref_mut() {
        tokio::select! {
            biased;
            result = sig.received() => {
                result.map_err(DaemonError::ShutdownSignal)?;
                return Ok(None);
            },
            result = connect(source.clone()) => result.map_err(DaemonError::Replication)?,
        }
    } else {
        connect(source.clone())
            .await
            .map_err(DaemonError::Replication)?
    };
    let root = database.replication_receiver_root();
    let repository =
        tokio::task::spawn_blocking(move || RedbBootstrapReceiverRepository::open(&root))
            .await
            .map_err(|_| DaemonError::Replication(ReplicationFailure::Unavailable))?
            .map_err(|error| DaemonError::Replication(storage(error)))?;
    let jobs = BootstrapReceiverJobs::from_repository(repository.clone());
    let store_instance = bootstrap_store_instance(database).map_err(DaemonError::Replication)?;
    let opening = open_managed_with_maintenance(
        &jobs,
        repository,
        peer.as_ref(),
        database.database_path().to_path_buf(),
        inputs,
        source,
        Some(&maintenance_storage),
        store_instance,
    );
    let opened = if let Some(sig) = signal {
        tokio::select! {
            biased;
            result = sig.received() => result.map(|()| None).map_err(DaemonError::ShutdownSignal),
            result = opening => result.map(Some).map_err(DaemonError::Replication),
        }
    } else {
        opening.await.map(Some).map_err(DaemonError::Replication)
    };
    let mut receiver = match opened {
        Ok(Some(receiver)) => receiver,
        Ok(None) => {
            jobs.drain()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            return Ok(None);
        }
        Err(error) => {
            jobs.drain()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            return Err(error);
        }
    };
    let mut initial_promised = source.lineage.leadership_epoch().get();
    if let Some((promised, _)) = maintenance_storage
        .read()
        .map_err(|_| DaemonError::MaintenanceDriver)?
        .ordinary_ref()
        .map_err(|_| DaemonError::MaintenanceDriver)?
        .read_promised_leadership_epoch()
        .map_err(DaemonError::MaintenanceStorage)?
    {
        receiver.record_promised_leadership_epoch(promised);
        initial_promised = initial_promised.max(promised.get());
    }
    // F-05: Always enforce voter exclusion windows whenever this node participates
    // in a configured voter set, even when `auto_failover = false`, so a passive
    // voter that renewed the primary's lease cannot grant an overlapping higher-epoch vote.
    let voter_exclusion = if !database.replication().voters.is_empty() {
        let fence = crate::replication_source::VoterExclusionFence::new(
            database.replication().lease_duration,
            source.lineage.leadership_epoch().get(),
            initial_promised,
            std::time::Instant::now(),
            true,
        );
        receiver.set_voter_exclusion(Some(Arc::clone(&fence)));
        Some(fence)
    } else {
        None
    };
    if !database.replication().voters.is_empty() {
        receiver.set_lease_duration(Some(database.replication().lease_duration));
    }
    if database.replication().auto_failover && !database.replication().voters.is_empty() {
        let mut voter_ids = Vec::with_capacity(database.replication().voters.len());
        for entry in &database.replication().voters {
            if let Some((hold_id, _, _)) = crate::daemon::promotion::parse_voter_entry(entry) {
                voter_ids.push(hold_id);
            }
        }
        receiver.set_auto_failover(crate::replication_source::AutoFailoverCoordinator::new(
            voter_ids,
            source.hold,
            database.replication().lease_duration,
            database.replication().election_timeout,
            std::time::Instant::now(),
        ));
    }
    let epoch_vote = crate::process_graph::FollowerEpochVoteConfig {
        voter_hold_id: source.hold,
        maintenance_storage,
        promised_epoch: receiver.promised_epoch_handle(),
        voter_exclusion: voter_exclusion.clone(),
    };
    let prepared = receiver.prepare_service().await;
    let (evidence, reads, notifier) = match prepared {
        Ok(value) => value,
        Err(error) => {
            receiver
                .close()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            return Err(DaemonError::Replication(storage(error)));
        }
    };
    let build = build_info_for_format(evidence.retained_metadata.storage_format_version().get())?;
    let process = riffdb_service::ServiceProcessMetadata::new(
        clocks.process_time().map_err(DaemonError::ProcessClock)?,
        build,
    );
    let routing = lifecycle.runtime_routing();
    let worker_promotion = database
        .replication()
        .auto_failover
        .then(|| Arc::clone(&promotion));
    let demotion_replay = crate::replication_role_state::load_verified_role_state(
        database.database_path(),
        database.alias(),
    )
    .ok()
    .flatten()
    .and_then(|role| crate::replication_role_state::resolve_demotion_replay_evidence(&role));
    let service = crate::process_graph::RunningFollowerService::start_with_epoch_vote(
        evidence,
        reads,
        notifier,
        database.projections_root(),
        database.projections(),
        activator,
        keys,
        config.audience().clone(),
        config.mcp_audience().cloned(),
        database.authorization_diagnostics(),
        database.environment().clone(),
        process,
        clocks,
        lifecycle,
        Some(promotion),
        Some(epoch_vote),
        demotion_replay,
    );
    let service = match service {
        Ok(service) => service,
        Err(error) => {
            receiver
                .close()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            return Err(DaemonError::GraphBuild(error));
        }
    };
    match RunningFollowerReceiver::start_with_routing_and_promotion(
        receiver,
        peer,
        routing,
        worker_promotion,
    ) {
        Ok(worker) => Ok(Some(RunningFollowerGeneration {
            worker,
            service,
            voter_exclusion,
        })),
        Err(error) => {
            service
                .shutdown()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            Err(DaemonError::Replication(error))
        }
    }
}
pub(super) async fn connect(
    source: FollowerSourceConfig,
) -> Result<Arc<replication_peer::VerifiedReplicationPeer>, ReplicationFailure> {
    let credential = tokio::task::spawn_blocking(move || {
        riffdb_auth::load_capability_token_file(source.credential.as_path())
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_| ReplicationFailure::Unavailable)?;
    Ok(Arc::new(
        replication_peer::VerifiedReplicationPeer::connect(source.tls, credential, source.database)
            .await?,
    ))
}

/// The instance identity a store bootstrapped here takes (`ADR-0398` decision
/// 3): the one a follower role state records, since that role state was bound
/// at startup and names the store it is for, and otherwise a new one. It is
/// used only when no store exists, since an existing store keeps its own.
fn bootstrap_store_instance(
    database: &DatabaseConfig,
) -> Result<riffdb_types::StoreInstanceId, ReplicationFailure> {
    match crate::replication_role_state::load_role_state_with_store_instance(
        database.database_path(),
        database.alias(),
    ) {
        Ok(Some(verified))
            if matches!(
                verified.role,
                crate::replication_role_state::PersistedReplicationRoleV1::AttachedFollower { .. }
            ) =>
        {
            Ok(verified.store_instance)
        }
        Ok(_) => crate::identifiers::ProductionIdentifierSources::new()
            .database_ids()
            .next_store_instance_id()
            .map_err(|_| ReplicationFailure::Unavailable),
        Err(_) => Err(ReplicationFailure::Unavailable),
    }
}

#[cfg(test)]
pub(super) async fn open_managed(
    jobs: &BootstrapReceiverJobs,
    repository: RedbBootstrapReceiverRepository,
    peer: &dyn ReplicationSourcePort,
    path: PathBuf,
    inputs: StartupValidationInputs,
    source: &FollowerSourceConfig,
) -> Result<FollowerReceiver, ReplicationFailure> {
    let store_instance = crate::identifiers::ProductionIdentifierSources::new()
        .database_ids()
        .next_store_instance_id()
        .map_err(|_| ReplicationFailure::Unavailable)?;
    open_managed_with_maintenance(
        jobs,
        repository,
        peer,
        path,
        inputs,
        source,
        None,
        store_instance,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn open_managed_with_maintenance(
    jobs: &BootstrapReceiverJobs,
    repository: RedbBootstrapReceiverRepository,
    peer: &dyn ReplicationSourcePort,
    path: PathBuf,
    inputs: StartupValidationInputs,
    source: &FollowerSourceConfig,
    maintenance_storage: Option<&crate::maintenance_adapter::SharedMaintenanceStorage>,
    store_instance: riffdb_types::StoreInstanceId,
) -> Result<FollowerReceiver, ReplicationFailure> {
    let probe_path = path.clone();
    let exists = tokio::task::spawn_blocking(move || match fs::symlink_metadata(probe_path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(ReplicationFailure::Source(
            riffdb_service::ReplicationStreamErrorV3::CorruptHistory,
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(ReplicationFailure::Unavailable),
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)??;
    if exists {
        match jobs
            .reopen_follower(
                path.clone(),
                inputs.clone(),
                source.lineage,
                source.hold,
                None,
            )
            .await
        {
            Ok(receiver) => return Ok(receiver),
            Err(error) => {
                jobs.drain().await.map_err(storage)?;
                if let Some(maint) = maintenance_storage
                    && try_repoint_follower_across_switchover(maint, peer, source)
                        .await
                        .unwrap_or(false)
                {
                    return jobs
                        .reopen_follower(
                            path.clone(),
                            inputs.clone(),
                            source.lineage,
                            source.hold,
                            None,
                        )
                        .await
                        .map_err(storage);
                }
                // Only a retained complete transfer may attempt the existing
                // candidate-publication recovery. The publisher still checks its
                // exact fence, inode bindings and non-regressing follower target.
                let recoverable = tokio::task::spawn_blocking(move || {
                    repository.recover_transfer().map(|stage| {
                        stage.is_some_and(|stage| {
                            stage.progress().page_count()
                                == stage.progress().manifest().page_count()
                        })
                    })
                })
                .await
                .map_err(|_| ReplicationFailure::Unavailable)?
                .map_err(storage)?;
                if !recoverable {
                    return Err(storage(error));
                }
            }
        }
    }
    let request = ReplicationRequest {
        database_id: source.lineage.database_id(),
        history_incarnation: source.lineage.history_incarnation(),
        leadership_epoch: source.lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Bootstrap {
            hold_id: *source.hold.as_bytes(),
            resume_manifest: vec![],
            after_page: 0,
        },
        after_sequence: 0,
        after_hash: [0; 32],
        after_frontier: DualFrontier::INITIAL,
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: source.lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
        max_catalog_version: riffdb_storage_api::MAX_SUPPORTED_REPLICATION_CATALOG_VERSION_V3,
    };
    let mut transfer = jobs.connect_managed(peer, request).await?;
    while !transfer.receive_next().await? {}
    let mut build = transfer
        .finish()?
        .materialize_managed(inputs, store_instance)
        .await
        .map_err(storage)?;
    while !build.advance().await.map_err(storage)? {}
    build.publish_and_follow(path).await.map_err(storage)
}
fn storage(error: StorageError) -> ReplicationFailure {
    ReplicationFailure::Source(riffdb_storage_api::ChangelogCursorErrorV3::from(error).into())
}

async fn try_repoint_follower_across_switchover(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    peer: &dyn ReplicationSourcePort,
    source: &FollowerSourceConfig,
) -> Result<bool, ReplicationFailure> {
    let maint_read = maintenance_storage.clone();
    let local_opt = tokio::task::spawn_blocking(move || {
        let slot = maint_read.read().ok()?;
        let owner = slot.ordinary_ref().ok()?;
        owner.read_attached_follower_history_state().ok().flatten()
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?;
    let Some(local_history) = local_opt else {
        return Ok(false);
    };
    if local_history.lineage().database_id() != source.lineage.database_id()
        || local_history.lineage().history_incarnation() != source.lineage.history_incarnation()
        || local_history.lineage().leadership_epoch() >= source.lineage.leadership_epoch()
    {
        return Ok(false);
    }
    let tail_req = ReplicationRequest {
        database_id: source.lineage.database_id(),
        history_incarnation: source.lineage.history_incarnation(),
        leadership_epoch: source.lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Tail,
        after_sequence: local_history.tail().sequence().get(),
        after_hash: local_history.tail().history_hash(),
        after_frontier: local_history.tail().frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: source.lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
        max_catalog_version: riffdb_storage_api::MAX_SUPPORTED_REPLICATION_CATALOG_VERSION_V3,
    };
    let mut stream = match peer.open(tail_req).await {
        Ok(s) => s,
        Err(_) => return Ok(false),
    };
    let first_item = tokio::time::timeout(Duration::from_secs(10), stream.next_item())
        .await
        .ok()
        .and_then(Result::ok)
        .flatten();
    drop(stream);
    let Some(riffdb_service::ReplicationItem::Frame(frame_bytes)) = first_item else {
        return Ok(false);
    };
    let Ok(frame) = ChangelogFrameV3::decode(&frame_bytes) else {
        return Ok(false);
    };
    let Some(anchor_receipt) = frame.receipts().first() else {
        return Ok(false);
    };
    if anchor_receipt.attribution() != riffdb_storage_api::ChangelogAttributionV3::Promotion {
        return Ok(false);
    }
    let Ok(encoded_anchor) = anchor_receipt.encode() else {
        return Ok(false);
    };
    let maint_write = maintenance_storage.clone();
    let new_lineage = source.lineage;
    let advanced = tokio::task::spawn_blocking(move || {
        let mut slot = maint_write.write().ok()?;
        let mut owner = slot.ordinary_mut().ok()?;
        owner
            .advance_attached_follower_to_switchover_anchor(new_lineage, &encoded_anchor)
            .ok()
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?;
    Ok(advanced.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication_bootstrap::BootstrapSourceJobs;
    use crate::replication_source::PublishedReplicationSource;
    use riffdb_storage_api::{ReadableDigestKey, ReplicationSourceHoldIdV1};
    use riffdb_types::{DigestKeyId, Timestamp};
    fn inputs() -> StartupValidationInputs {
        let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
        StartupValidationInputs::new(
            Timestamp::new(1000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        )
    }
    fn source_config(lineage: riffdb_storage_api::ChangelogLineageV3) -> FollowerSourceConfig {
        use riffdb_config::*;
        FollowerSourceConfig {
            tls: TlsClientConfig::new(
                CanonicalHttpsEndpoint::parse("https://primary.example:7443").unwrap(),
                ProtectedFilePath::new(PathBuf::from("/etc/riffdb/ca.pem")).unwrap(),
                TlsServerIdentity::parse("primary.example").unwrap(),
                Duration::from_secs(5),
                Duration::from_secs(30),
                NonZeroU32::MIN,
                NonZeroU32::MIN,
            )
            .unwrap(),
            credential: ProtectedFilePath::new(PathBuf::from("/etc/riffdb/token")).unwrap(),
            database: DatabaseAlias::default_alias(),
            lineage,
            hold: ReplicationSourceHoldIdV1::new([0x79; 16]).unwrap(),
        }
    }
    struct Peer {
        source: PublishedReplicationSource,
        opens: std::sync::atomic::AtomicUsize,
    }
    impl ReplicationSourcePort for Peer {
        fn open(
            &self,
            request: ReplicationRequest,
        ) -> riffdb_service::ReplicationFuture<'_, Box<dyn riffdb_service::ReplicationItemSource>>
        {
            self.opens.fetch_add(1, Ordering::SeqCst);
            self.source.open(request)
        }
    }
    // req: REP-002, REP-003, REC-001
    #[tokio::test]
    async fn daemon_managed_start_bootstraps_then_reopens_without_new_source_construction() {
        let scope = tempfile::tempdir().unwrap();
        let source_path = scope.path().join("primary.redb");
        let mut startup = crate::startup::open_redb_startup_with_commit_profile(
            &source_path,
            inputs(),
            &ProductionIdentifierSources::new().database_ids(),
            riffdb_storage_redb::RedbCommitProfile::Standard,
        )
        .unwrap();
        let publications = startup.take_replication_publications().unwrap();
        let (_, _, _, _, _, ports) = startup.into_parts();
        let history = ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history();
        let config = source_config(history.lineage());
        let peer = Peer {
            source: PublishedReplicationSource::new(
                publications,
                BootstrapSourceJobs::from_repository(
                    ports
                        .bootstrap_repository(&scope.path().join("source-artifacts"))
                        .unwrap(),
                ),
            ),
            opens: 0.into(),
        };
        let repository =
            RedbBootstrapReceiverRepository::open(&scope.path().join("receiver")).unwrap();
        let jobs = BootstrapReceiverJobs::from_repository(repository.clone());
        let path = scope.path().join("follower.redb");
        let receiver = open_managed(
            &jobs,
            repository.clone(),
            &peer,
            path.clone(),
            inputs(),
            &config,
        )
        .await
        .unwrap();
        receiver.close().await.unwrap();
        assert_eq!(peer.opens.load(Ordering::SeqCst), 1);
        let receiver = open_managed(&jobs, repository, &peer, path.clone(), inputs(), &config)
            .await
            .unwrap();
        assert_eq!(
            peer.opens.load(Ordering::SeqCst),
            1,
            "validated reopen never creates a fresh source hold"
        );
        receiver.close().await.unwrap();
        jobs.drain().await.unwrap();
        let checked = crate::startup::open_redb_follower_startup(&path, inputs()).unwrap();
        assert_eq!(checked.database_id, history.lineage().database_id());
    }
}
