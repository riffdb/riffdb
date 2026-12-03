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

/// Backoff bounds while a follower's source is unavailable at start.
const OPEN_RETRY_INITIAL: Duration = Duration::from_millis(100);
const OPEN_RETRY_MAXIMUM: Duration = Duration::from_secs(2);

/// A follower generation belongs to the same per-database daemon owner as a source.
/// Transport admission closes before this value drains the applier and readers.
pub(super) struct RunningFollowerGeneration {
    worker: RunningFollowerReceiver,
    service: crate::process_graph::RunningFollowerService,
}
impl RunningFollowerGeneration {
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
    // A member streams only under its own member leaf (CPC-024): one its plane
    // would refuse is refused here, before any source is asked.
    if crate::control_plane_host::hosted()
        && !crate::control_plane_host::own_member_leaf_usable().await
    {
        return Err(DaemonError::Config(
            ServerConfigError::ControlPlaneWithoutMemberCertificate,
        ));
    }
    let peer = if let Some(sig) = signal.as_deref_mut() {
        tokio::select! {
            biased;
            result = sig.received() => {
                result.map_err(DaemonError::ShutdownSignal)?;
                return Ok(None);
            },
            result = follower_peer(source.clone()) => result.map_err(DaemonError::Replication)?,
        }
    } else {
        follower_peer(source.clone())
            .await
            .map_err(DaemonError::Replication)?
    };
    let store_instance = bootstrap_store_instance(database).map_err(DaemonError::Replication)?;
    // An empty directory joining from its join file names the file's
    // designee and lineage in its first bootstrap (ADR-0414 Amendments 1
    // and 2): a source that refuses that lineage means the file is stale.
    let first_bootstrap = crate::control_plane_host::first_bootstrap_from_join_file()
        && matches!(
            fs::symlink_metadata(database.database_path()),
            Err(error) if error.kind() == io::ErrorKind::NotFound
        );
    // A source that is unavailable for now, or that does not yet record this
    // node as a member (CPC-024), such as a primary whose control
    // plane has not yet designated it and so refuses every write, including
    // the stream's own audit, is retried at a bounded backoff until it serves
    // or the process is told to stop. Every other refusal ends the start.
    let mut retry = OPEN_RETRY_INITIAL;
    // A refusal that lasts the stall period is reported (RDB-LOG-0309).
    let mut refusals = crate::replication_follower_refusal::SourceRefusalMonitor::new();
    // The designee the previous round's members agreed on and the file
    // records, which this round opens to first (ADR-0410 Amendment 7
    // decision 4).
    let mut hinted = None;
    let mut receiver = 'rounds: loop {
        // An empty node joining from its file opens, in one round, to the
        // designee the members' hint names, else the one the file names, and
        // then to every other member it records, in node id order (ADR-0410
        // Amendment 4 decision 4, Amendment 7 decision 4). Any other start
        // opens to the member its plane designates.
        #[cfg(feature = "test-fixtures")]
        if first_bootstrap {
            crate::control_plane_host::fixture::hold_join_round().await;
        }
        let targets: Vec<Option<String>> = if first_bootstrap {
            let round = crate::control_plane_host::bootstrap_round(hinted);
            if round.is_empty() {
                vec![None]
            } else {
                round.into_iter().map(Some).collect()
            }
        } else {
            vec![None]
        };
        let members = targets.len();
        // The hints of this round's `NOT_DESIGNEE` answers.
        let mut hints = Vec::with_capacity(members);
        let mut latest = None;
        for target in targets {
            let target_peer: Arc<dyn ReplicationSourcePort> = match target {
                Some(endpoint) => Arc::new(DesigneePeer {
                    source: source.clone(),
                    endpoint: Some(endpoint),
                }),
                None => Arc::clone(&peer),
            };
            let root = database.replication_receiver_root();
            let repository =
                tokio::task::spawn_blocking(move || RedbBootstrapReceiverRepository::open(&root))
                    .await
                    .map_err(|_| DaemonError::Replication(ReplicationFailure::Unavailable))?
                    .map_err(|error| DaemonError::Replication(storage(error)))?;
            let jobs = BootstrapReceiverJobs::from_repository(repository.clone());
            let opening = open_managed_with_maintenance(
                &jobs,
                repository,
                target_peer.as_ref(),
                database.database_path().to_path_buf(),
                inputs.clone(),
                source,
                Some(&maintenance_storage),
                store_instance,
            );
            let opened = if let Some(sig) = signal.as_deref_mut() {
                tokio::select! {
                    biased;
                    result = sig.received() => result.map(|()| None).map_err(DaemonError::ShutdownSignal),
                    result = opening => result.map(Some).map_err(DaemonError::Replication),
                }
            } else {
                opening.await.map(Some).map_err(DaemonError::Replication)
            };
            let error = match opened {
                Ok(Some(receiver)) => {
                    refusals.accepted();
                    break 'rounds receiver;
                }
                Ok(None) => {
                    jobs.drain()
                        .await
                        .map_err(|error| DaemonError::Replication(storage(error)))?;
                    return Ok(None);
                }
                Err(error) => error,
            };
            jobs.drain()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)))?;
            // A member with a store that is told its source is not the
            // designee re-reads its applied designation at the next open
            // (ADR-0414 Amendment 3 decision 3); an empty joiner moves on to
            // the next member of its round (ADR-0410 Amendment 4 decision 4).
            let retried = matches!(
                &error,
                DaemonError::Replication(
                    ReplicationFailure::Unavailable
                        | ReplicationFailure::NotMember
                        | ReplicationFailure::NotDesignee(_)
                        | ReplicationFailure::Source(
                            riffdb_service::ReplicationStreamErrorV3::Unavailable,
                        ),
                )
            );
            if !retried {
                // A member whose registration acknowledged past the
                // anchor is never bootstrapped again: reported at once,
                // not retried, and its start ends (ADR-0410 Amendment 3
                // decision 6).
                if let DaemonError::Replication(
                    failure @ ReplicationFailure::BootstrapNotPermitted,
                ) = error
                {
                    refusals.refused_terminally(failure);
                }
                // A member that admits this joiner as designee and refuses
                // its file's lineage means the file is stale (ADR-0410
                // Amendment 4 decision 6).
                if first_bootstrap
                    && matches!(
                        error,
                        DaemonError::Replication(ReplicationFailure::Source(
                            riffdb_service::ReplicationStreamErrorV3::ForeignLineage
                        ))
                    )
                {
                    return Err(DaemonError::Config(ServerConfigError::ControlPlaneJoin(
                        crate::config::ControlPlaneJoinRefusal::JoinFileStale,
                    )));
                }
                return Err(error);
            }
            if let DaemonError::Replication(ReplicationFailure::NotDesignee(hint)) = error {
                hints.push(hint);
            }
            if let DaemonError::Replication(failure) = error {
                latest = Some(failure);
            }
        }
        // ADR-0410 Amendment 7 decision 4: a round shows the file stale only
        // when every other member it records answers NOT_DESIGNEE, every
        // hint names the same node, and the file records no member with that
        // node id. Agreeing hints naming a recorded member show the file
        // current, and the next round opens to that member first; hints that
        // disagree, or any other answer, show nothing. A member with a store
        // ignores the hint.
        let agreed = hints
            .first()
            .copied()
            .filter(|first| hints.iter().all(|hint| hint == first));
        hinted = None;
        if first_bootstrap && let Some(designee) = agreed {
            if crate::control_plane_host::join_file_records(designee) {
                hinted = Some(designee);
            } else if hints.len() == members {
                return Err(DaemonError::Config(ServerConfigError::ControlPlaneJoin(
                    crate::config::ControlPlaneJoinRefusal::JoinFileStale,
                )));
            }
        }
        // A test observes each retried join round and the hint it agreed on.
        #[cfg(feature = "test-fixtures")]
        if first_bootstrap {
            crate::control_plane_host::fixture::observe(&format!(
                "join-round-retried\t{}\t{}",
                hints.len(),
                hinted.map_or(0, std::num::NonZeroU64::get)
            ));
        }
        if let Some(failure) = latest {
            refusals.refused(failure);
        }
        if let Some(sig) = signal.as_deref_mut() {
            tokio::select! {
                biased;
                result = sig.received() => {
                    result.map_err(DaemonError::ShutdownSignal)?;
                    return Ok(None);
                }
                () = tokio::time::sleep(retry) => {}
            }
        } else {
            tokio::time::sleep(retry).await;
        }
        retry = retry.saturating_mul(2).min(OPEN_RETRY_MAXIMUM);
    };
    receiver.set_control_vote(crate::control_plane_host::vote_cell());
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
    let demotion_replay = crate::replication_role_state::load_verified_role_state(
        database.database_path(),
        database.alias(),
    )
    .ok()
    .flatten()
    .and_then(|role| crate::replication_role_state::resolve_demotion_replay_evidence(&role));
    let service = crate::process_graph::RunningFollowerService::start_with_demotion_replay(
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
    match RunningFollowerReceiver::start_with_routing(receiver, peer, routing) {
        Ok(worker) => Ok(Some(RunningFollowerGeneration { worker, service })),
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
    let path = source.credential.as_path().to_path_buf();
    let credential =
        tokio::task::spawn_blocking(move || riffdb_auth::load_capability_token_file(&path))
            .await
            .map_err(|_| ReplicationFailure::Unavailable)?
            .map_err(|_| ReplicationFailure::Unavailable)?;
    // Under a control plane the source is a member: the stream runs on its
    // cluster listener under this node's member leaf (ADR-0393 decisions 6
    // and 8, CPC-024). It is whichever primary the plane last designated,
    // and may be down while this node restarts: the peer then connects on
    // first use, so the local store reopens and the plane runs.
    let peer = if crate::control_plane_host::hosted() {
        let endpoint = crate::control_plane_host::designee_endpoint()
            .ok_or(ReplicationFailure::Unavailable)?;
        let channel = crate::control_plane_host::member_source_channel(&endpoint)
            .await
            .ok_or(ReplicationFailure::Unavailable)?;
        replication_peer::VerifiedReplicationPeer::over_member_channel(
            channel,
            credential,
            source.database,
        )
    } else {
        let tls = source.tls.ok_or(ReplicationFailure::Unavailable)?;
        replication_peer::VerifiedReplicationPeer::connect(tls, credential, source.database).await?
    };
    Ok(Arc::new(peer))
}

/// The follower's source under a control plane (ADR-0387 decision 10,
/// ADR-0414 decision 4(f)): each stream it opens resolves the member the
/// plane designates at that moment, so a member or learner re-targets when
/// the designation changes, without a restart or a configured endpoint. It
/// streams on that member's cluster listener under this node's member leaf
/// and hold, with the plane's credential read at each open (NET-007).
struct DesigneePeer {
    source: FollowerSourceConfig,
    /// A member an empty joiner's round opens to instead of the designee
    /// (ADR-0410 Amendment 4 decision 4).
    endpoint: Option<String>,
}

impl DesigneePeer {
    async fn peer(&self) -> Result<replication_peer::VerifiedReplicationPeer, ReplicationFailure> {
        // The member the plane designates now, or before any designation
        // the one the join file names; never a configured endpoint
        // (ADR-0414 Amendment 1 decision 4).
        let endpoint = match &self.endpoint {
            Some(endpoint) => endpoint.clone(),
            None => crate::control_plane_host::designee_endpoint()
                .ok_or(ReplicationFailure::Unavailable)?,
        };
        let channel = crate::control_plane_host::member_source_channel(&endpoint)
            .await
            .ok_or(ReplicationFailure::Unavailable)?;
        let path = self.source.credential.as_path().to_path_buf();
        let credential =
            tokio::task::spawn_blocking(move || riffdb_auth::load_capability_token_file(&path))
                .await
                .map_err(|_| ReplicationFailure::Unavailable)?
                .map_err(|_| ReplicationFailure::Unavailable)?;
        Ok(
            replication_peer::VerifiedReplicationPeer::over_member_channel(
                channel,
                credential,
                self.source.database.clone(),
            ),
        )
    }
}

impl ReplicationSourcePort for DesigneePeer {
    fn primary_fence_source_evidence(
        &self,
        request: riffdb_service::PrimaryFenceRequestV1,
        applied: riffdb_service::ChangelogHistoryPointV3,
    ) -> riffdb_service::ReplicationFuture<'_, riffdb_service::PrimaryFenceSourceEvidenceV1> {
        Box::pin(async move {
            self.peer()
                .await?
                .primary_fence_source_evidence(request, applied)
                .await
        })
    }

    fn open(
        &self,
        request: ReplicationRequest,
    ) -> riffdb_service::ReplicationFuture<'_, Box<dyn riffdb_service::ReplicationItemSource>> {
        Box::pin(async move { self.peer().await?.open(request).await })
    }
}

/// The source a follower generation streams from: under a control plane,
/// the plane's designee at each stream; otherwise the configured source.
async fn follower_peer(
    source: FollowerSourceConfig,
) -> Result<Arc<dyn ReplicationSourcePort>, ReplicationFailure> {
    if crate::control_plane_host::hosted() {
        return Ok(Arc::new(DesigneePeer {
            source,
            endpoint: None,
        }));
    }
    Ok(connect(source).await?)
}

/// The instance identity a store bootstrapped here takes (`ADR-0398` decision
/// 3): the one the follower role state bound at startup records, since that
/// role state names the store it is for, and otherwise a new one. The role
/// state is read once, at startup; this never reads it again. It is used only
/// when no store exists, since an existing store keeps its own.
fn bootstrap_store_instance(
    database: &DatabaseConfig,
) -> Result<riffdb_types::StoreInstanceId, ReplicationFailure> {
    match database.bound_store_instance() {
        Some(store_instance) => Ok(store_instance),
        None => crate::identifiers::ProductionIdentifierSources::new()
            .database_ids()
            .next_store_instance_id()
            .map_err(|_| ReplicationFailure::Unavailable),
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
    let mut lineage = source.lineage;
    // The history of a store this start rebuilds from the designee instead
    // of reopening (ADR-0410 decision 3), and whether it is a deposed
    // primary's (Amendment 9 decision 4).
    let mut rebuilding = None;
    let mut rebuilding_primary = false;
    if exists
        && crate::control_plane_host::hosted()
        && let Some(maint) = maintenance_storage
    {
        // A deposed primary whose designee sent its `Fork` anchor alone
        // converts its store into a follower attached at the anchor, in one
        // durable transaction, before it reopens as one (ADR-0410 Amendment
        // 9 decision 3). A refused conversion leaves the primary store, which
        // no reopen admits, so this start fails and the store is kept.
        if let Some(crate::control_plane_host::DeposedAnswer::Cross(anchor)) =
            crate::control_plane_host::take_deposed_answer()
        {
            let converted = convert_deposed_primary(maint, anchor).await;
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(if converted {
                "deposed-crossed"
            } else {
                "deposed-crossing-refused"
            });
            let _ = converted;
        }
        // A receiver sent a designee's `Fork` anchor alone asked for this
        // start to cross it in place (ADR-0410 decision 2) before the store
        // reopens. The designee's answer decides: crossed, behind its anchor
        // (rebuild), foreign (terminal) or unavailable (retried by the next
        // anchor it sends) (Amendment 5 decision 3).
        if crate::control_plane_host::take_fork_crossing() {
            let outcome = try_cross_fork_anchor(maint, peer).await;
            #[cfg(feature = "test-fixtures")]
            {
                use crate::control_plane_host::CrossingOutcome;
                crate::control_plane_host::fixture::observe(match outcome {
                    CrossingOutcome::Crossed => "fork-crossed",
                    CrossingOutcome::Behind => "fork-crossing-behind",
                    CrossingOutcome::Foreign => "fork-crossing-refused",
                    CrossingOutcome::Unavailable => "fork-crossing-unavailable",
                });
            }
            crate::control_plane_host::fork_crossing_done(outcome);
        }
        // Under a control plane the store's own lineage governs: it moves
        // across a `Fork` without a configured source.
        if let Some(local) = local_follower_history(maint).await? {
            lineage = local.lineage();
            // A store the designee's anchor cannot cross in place is rebuilt
            // into a sibling store, which publication swaps in only if the
            // store is a prefix of the designee's history (ADR-0410
            // decision 3).
            if crate::control_plane_host::rebuild_pending() {
                rebuilding = Some(local);
            }
        } else if crate::control_plane_host::rebuild_pending()
            && let Some(primary) = local_primary_history(maint).await?
        {
            // A deposed primary behind the designee's anchor is rebuilt as
            // any member is; its primary store is kept, serving no read,
            // until the sibling validates (Amendment 9 decision 4).
            lineage = primary.lineage();
            rebuilding = Some(primary);
            rebuilding_primary = true;
        }
    }
    if let Some(local) = rebuilding {
        let rebuilt = rebuild_from_designee(
            jobs,
            peer,
            path,
            inputs,
            source,
            (local, rebuilding_primary),
            store_instance,
        )
        .await;
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&match &rebuilt {
            Ok(_) => "rebuilt".to_owned(),
            Err(RebuildFailure::NotAPrefix) => "rebuild-refused".to_owned(),
            Err(RebuildFailure::Failed(failure)) => format!("rebuild-incomplete\t{failure:?}"),
        });
        return match rebuilt {
            Ok(receiver) => {
                crate::control_plane_host::rebuild_done(Some(true));
                Ok(receiver)
            }
            // A store past its fork point is refused as diverged with its
            // data kept (CPC-011, CPC-029); its receiver ends as any foreign
            // lineage does.
            Err(RebuildFailure::NotAPrefix) => {
                crate::control_plane_host::rebuild_done(Some(false));
                Err(ReplicationFailure::Source(
                    riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
                ))
            }
            // A rebuild's bootstrap refused as not permitted is terminal
            // (ADR-0410 Amendment 5 decision 4), with the store kept.
            Err(RebuildFailure::Failed(failure @ ReplicationFailure::BootstrapNotPermitted)) => {
                crate::control_plane_host::rebuild_done(Some(false));
                Err(failure)
            }
            Err(RebuildFailure::Failed(failure)) => {
                crate::control_plane_host::rebuild_done(None);
                Err(failure)
            }
        };
    }
    if exists {
        match jobs
            .reopen_follower(path.clone(), inputs.clone(), lineage, source.hold, None)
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
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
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
/// Why a rebuild did not swap its store in.
enum RebuildFailure {
    /// The store holds a frame past its fork point (CPC-029).
    NotAPrefix,
    /// Not completed; the next start resumes it.
    Failed(ReplicationFailure),
}

/// Rebuilds the store whose history is `local` from the designee into a
/// sibling store under its registration and the bootstrap transfer limits,
/// naming the store's own lineage, and swaps it in only if the store is a
/// prefix of the designee's history and the vote still maps to the
/// designee's epoch (ADR-0410 decision 3, CPC-029). The old store stays
/// until the swap; a kill at any step resumes from the retained transfer.
async fn rebuild_from_designee(
    jobs: &BootstrapReceiverJobs,
    peer: &dyn ReplicationSourcePort,
    path: PathBuf,
    inputs: StartupValidationInputs,
    source: &FollowerSourceConfig,
    (local, primary): (riffdb_storage_api::ChangelogHistoryStateV3, bool),
    store_instance: riffdb_types::StoreInstanceId,
) -> Result<FollowerReceiver, RebuildFailure> {
    let lineage = local.lineage();
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Bootstrap {
            hold_id: *source.hold.as_bytes(),
            resume_manifest: vec![],
            after_page: 0,
        },
        after_sequence: 0,
        after_hash: [0; 32],
        after_frontier: DualFrontier::INITIAL,
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
    };
    let failed = RebuildFailure::Failed;
    let mut transfer = jobs.connect_managed(peer, request).await.map_err(failed)?;
    while !transfer.receive_next().await.map_err(failed)? {}
    let build = transfer
        .finish()
        .map_err(failed)?
        .materialize_managed(inputs, store_instance)
        .await
        .map_err(|error| failed(storage(error)))?;
    let mut build = if primary {
        build.rebuilding_over_primary(local)
    } else {
        build.rebuilding_over(local)
    };
    while !build
        .advance()
        .await
        .map_err(|error| failed(storage(error)))?
    {}
    if !build
        .rebuilds_a_prefix()
        .await
        .map_err(|error| failed(storage(error)))?
    {
        return Err(RebuildFailure::NotAPrefix);
    }
    build
        .publish_and_follow(path)
        .await
        .map_err(|error| failed(storage(error)))
}

fn storage(error: StorageError) -> ReplicationFailure {
    ReplicationFailure::Source(riffdb_storage_api::ChangelogCursorErrorV3::from(error).into())
}

/// The attached follower history of the store, if it is one.
async fn local_follower_history(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, ReplicationFailure> {
    let maint_read = maintenance_storage.clone();
    tokio::task::spawn_blocking(move || {
        let slot = maint_read.read().ok()?;
        let owner = slot.ordinary_ref().ok()?;
        owner.read_attached_follower_history_state().ok().flatten()
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)
}

/// The history of a deposed primary's closed store, read from its history
/// roots once its journal suffix is replayed (ADR-0410 Amendment 9 decision
/// 4); `None` for an attached follower or a store that cannot be read.
async fn local_primary_history(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, ReplicationFailure> {
    let maint_read = maintenance_storage.clone();
    tokio::task::spawn_blocking(move || {
        let slot = maint_read.read().ok()?;
        let owner = slot.ordinary_ref().ok()?;
        owner.recover_primary_history_state().ok().flatten()
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)
}

/// Converts a deposed primary's closed store across the designee's `Fork`
/// anchor in one durable transaction (ADR-0410 Amendment 9 decision 3); the
/// store checks the anchor and its own tail again. True once converted.
async fn convert_deposed_primary(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    anchor: Vec<u8>,
) -> bool {
    let maint_write = maintenance_storage.clone();
    tokio::task::spawn_blocking(move || {
        let mut slot = maint_write.write().ok()?;
        let mut owner = slot.ordinary_mut().ok()?;
        owner.demote_primary_across_fork_anchor(&anchor).ok()
    })
    .await
    .ok()
    .flatten()
    .is_some()
}

/// A deposed primary's designee answer to a follower open of its own
/// lineage and tail (ADR-0410 Amendment 9 decision 2).
pub(super) enum DeposedProbe {
    /// The designee's `Fork` anchor alone, encoded: the store is at its
    /// predecessor tail.
    Cross(Vec<u8>),
    /// `BEHIND_FORK_ANCHOR`: the store is rebuilt.
    Behind,
    /// `FOREIGN_LINEAGE`, or an anchor this store cannot cross: terminal.
    Foreign,
    /// `UNAVAILABLE`, any other refusal or the transport's: nothing is
    /// decided, and the probe is retried at a bounded backoff.
    Retry,
}

/// Probes the designee with the existing follower open under this node's
/// membership hold, naming its primary store's own lineage and tail
/// (ADR-0410 Amendment 9 decision 2). The designee classifies it as any
/// member's. Nothing is written to the store; the stream is dropped after
/// its first item.
pub(super) async fn probe_designee(
    source: &FollowerSourceConfig,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
) -> DeposedProbe {
    let answered = |failure: ReplicationFailure| match failure {
        ReplicationFailure::BehindForkAnchor => DeposedProbe::Behind,
        ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::ForeignLineage) => {
            DeposedProbe::Foreign
        }
        _ => DeposedProbe::Retry,
    };
    let peer = DesigneePeer {
        source: source.clone(),
        endpoint: None,
    };
    let lineage = history.lineage();
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Follower {
            hold_id: *source.hold.as_bytes(),
        },
        after_sequence: history.tail().sequence().get(),
        after_hash: history.tail().history_hash(),
        after_frontier: history.tail().frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
    };
    let mut stream = match tokio::time::timeout(Duration::from_secs(30), peer.open(request)).await {
        Err(_) => return DeposedProbe::Retry,
        Ok(Err(failure)) => return answered(failure),
        Ok(Ok(stream)) => stream,
    };
    let first = match tokio::time::timeout(Duration::from_secs(10), stream.next_item()).await {
        Err(_) => return DeposedProbe::Retry,
        Ok(Err(failure)) => return answered(failure),
        Ok(Ok(first)) => first,
    };
    drop(stream);
    // Anything but one frame of another incarnation decides nothing.
    let Some(riffdb_service::ReplicationItem::Frame(frame_bytes)) = first else {
        return DeposedProbe::Retry;
    };
    let Ok(frame) = ChangelogFrameV3::decode(&frame_bytes) else {
        return DeposedProbe::Retry;
    };
    let [anchor] = frame.receipts() else {
        return DeposedProbe::Retry;
    };
    if anchor.binding().history_incarnation == lineage.history_incarnation() {
        return DeposedProbe::Retry;
    }
    if anchor.attribution() != riffdb_storage_api::ChangelogAttributionV3::Promotion
        || anchor.binding().predecessor.is_some()
    {
        return DeposedProbe::Foreign;
    }
    match anchor.encode() {
        Ok(encoded) => DeposedProbe::Cross(encoded),
        Err(_) => DeposedProbe::Foreign,
    }
}

/// Crosses the designee's `Fork` anchor in place from this store's applied
/// point (ADR-0410 decision 2): a `Tail` open at the store's own lineage and
/// tail, which a ready designee answers with its anchor alone only when the
/// anchor's inheritance fact names exactly that point (Amendment 5 decision
/// 2). The store checks the anchor and the fact again and installs the new
/// lineage in one durable transaction. A refusal arriving as the stream's
/// first item is the same answer as one returned by the open, and is decoded
/// as such (Amendment 5 decision 3); the store is unchanged unless crossed.
async fn try_cross_fork_anchor(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    peer: &dyn ReplicationSourcePort,
) -> crate::control_plane_host::CrossingOutcome {
    use crate::control_plane_host::CrossingOutcome;
    // The designee's typed answer, whether returned by the open or as the
    // stream's first item.
    let answered = |failure: ReplicationFailure| match failure {
        ReplicationFailure::BehindForkAnchor => CrossingOutcome::Behind,
        ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::ForeignLineage) => {
            CrossingOutcome::Foreign
        }
        _ => CrossingOutcome::Unavailable,
    };
    let Ok(Some(local)) = local_follower_history(maintenance_storage).await else {
        return CrossingOutcome::Unavailable;
    };
    let lineage = local.lineage();
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Tail,
        after_sequence: local.tail().sequence().get(),
        after_hash: local.tail().history_hash(),
        after_frontier: local.tail().frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
    };
    let mut stream = match peer.open(request).await {
        Ok(stream) => stream,
        Err(failure) => return answered(failure),
    };
    let first = match tokio::time::timeout(Duration::from_secs(10), stream.next_item()).await {
        Err(_) => return CrossingOutcome::Unavailable,
        Ok(Err(failure)) => return answered(failure),
        Ok(Ok(first)) => first,
    };
    drop(stream);
    // Anything but one frame of another incarnation decides nothing.
    let Some(riffdb_service::ReplicationItem::Frame(frame_bytes)) = first else {
        return CrossingOutcome::Unavailable;
    };
    let Ok(frame) = ChangelogFrameV3::decode(&frame_bytes) else {
        return CrossingOutcome::Unavailable;
    };
    let [anchor] = frame.receipts() else {
        return CrossingOutcome::Unavailable;
    };
    if anchor.binding().history_incarnation == lineage.history_incarnation() {
        return CrossingOutcome::Unavailable;
    }
    // An anchor this store cannot cross fails closed, with the store kept.
    if anchor.attribution() != riffdb_storage_api::ChangelogAttributionV3::Promotion
        || anchor.binding().predecessor.is_some()
    {
        return CrossingOutcome::Foreign;
    }
    let Ok(encoded) = anchor.encode() else {
        return CrossingOutcome::Foreign;
    };
    let maint_write = maintenance_storage.clone();
    let crossed = tokio::task::spawn_blocking(move || {
        let mut slot = maint_write.write().ok()?;
        let mut owner = slot.ordinary_mut().ok()?;
        owner
            .advance_attached_follower_across_fork_anchor(&encoded)
            .ok()
    })
    .await;
    match crossed {
        Ok(Some(_)) => CrossingOutcome::Crossed,
        Ok(None) => CrossingOutcome::Foreign,
        Err(_) => CrossingOutcome::Unavailable,
    }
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
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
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

/// The first and largest waits between a deposed primary's probes.
const DEPOSED_PROBE_INITIAL: Duration = Duration::from_millis(250);
const DEPOSED_PROBE_MAXIMUM: Duration = Duration::from_secs(5);

/// Watches the control-plane database for a primary deposed by a `Fork` of
/// another node, at start or once it applies that designation, and probes
/// that designee with a follower open of its own lineage and tail under its
/// membership hold (ADR-0410 Amendment 9 decisions 1 and 2). Until an
/// answer decides, the primary graph keeps its store, admits no write,
/// releases nothing and reports its frontier as before. `UNAVAILABLE` and
/// any undecided answer are retried at a bounded backoff; `FOREIGN_LINEAGE`
/// is terminal (decision 5). An anchor sent alone or `BEHIND_FORK_ANCHOR`
/// is handed to the server loop, which closes the primary graph and starts
/// the follower runtime that converts or rebuilds the store.
pub(super) fn spawn_deposed_probe(
    database_index: usize,
    alias: &DatabaseAlias,
    events: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) -> Option<TokioJoinHandle<()>> {
    if !crate::control_plane_host::hosted() {
        return None;
    }
    let (alias, events) = (alias.clone(), events.clone());
    Some(tokio::spawn(async move {
        let mut retry = DEPOSED_PROBE_INITIAL;
        loop {
            tokio::time::sleep(retry).await;
            let Some((source, history)) = crate::control_plane_host::deposed_probe(&alias) else {
                retry = DEPOSED_PROBE_INITIAL;
                continue;
            };
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(&format!(
                "deposed-probe\t{}",
                history.tail().sequence().get()
            ));
            let answer = match probe_designee(&source, history).await {
                DeposedProbe::Cross(anchor) => {
                    crate::control_plane_host::DeposedAnswer::Cross(anchor)
                }
                DeposedProbe::Behind => crate::control_plane_host::DeposedAnswer::Rebuild,
                DeposedProbe::Foreign => {
                    #[cfg(feature = "test-fixtures")]
                    crate::control_plane_host::fixture::observe(
                        "follower-ended\tSource(ForeignLineage)",
                    );
                    return;
                }
                DeposedProbe::Retry => {
                    retry = retry.saturating_mul(2).min(DEPOSED_PROBE_MAXIMUM);
                    continue;
                }
            };
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(match &answer {
                crate::control_plane_host::DeposedAnswer::Cross(_) => "deposed-answer\tanchor",
                crate::control_plane_host::DeposedAnswer::Rebuild => "deposed-answer\tbehind",
            });
            if events
                .send(MultiDatabaseEvent::Deposed(
                    database_index,
                    Box::new(DeposedRestart { answer, source }),
                ))
                .await
                .is_err()
            {
                return;
            }
            retry = DEPOSED_PROBE_MAXIMUM;
        }
    }))
}

/// A deposed primary's decisive designee answer and the member source its
/// follower runtime starts over (ADR-0410 Amendment 9 decisions 2 and 6).
pub(crate) struct DeposedRestart {
    answer: crate::control_plane_host::DeposedAnswer,
    source: FollowerSourceConfig,
}

/// Whether a stopped generation restarts as a follower over its store: a
/// control-plane follower whose designee moved to another incarnation, which
/// crosses the `Fork` anchor in place before it reopens (ADR-0410 decision
/// 2), a follower a test asked to restart, or a deposed primary whose graph
/// closed to start its follower runtime (Amendment 9 decision 6).
pub(super) fn restarts_as_follower(graph: &MultiDatabaseGraph) -> bool {
    if graph.follower.is_none() {
        return crate::control_plane_host::deposed_restart_pending();
    }
    crate::control_plane_host::fork_crossing_requested() || generation_restart_requested()
}

/// Whether a test asked for a follower generation's restart over the same
/// store; never outside test fixtures.
fn generation_restart_requested() -> bool {
    #[cfg(feature = "test-fixtures")]
    {
        crate::control_plane_host::fixture::take_generation_restart()
    }
    #[cfg(not(feature = "test-fixtures"))]
    {
        false
    }
}

/// Closes a deposed primary's serving graph for the follower runtime that
/// acts on its designee's answer (ADR-0410 Amendment 9 decision 6): its
/// database names , whose lineage comes from the store's history
/// roots and hold from the control store, never from configuration; the
/// graph's runtime monitor then restarts it as a follower over the store.
/// Anything but a serving primary graph is left as it is.
pub(super) fn close_deposed_primary(
    config: &mut ServerConfig,
    graph: Option<&MultiDatabaseGraph>,
    DeposedRestart { answer, source }: DeposedRestart,
) {
    let Some(graph) = graph else {
        return;
    };
    if graph.deprovisioned
        || graph.follower.is_some()
        || crate::control_plane_host::deposed_restart_pending()
    {
        return;
    }
    let Some(database) = config
        .databases_mut()
        .iter_mut()
        .find(|database| database.alias() == &graph.alias)
    else {
        return;
    };
    database.set_follower_override(Some(source));
    crate::control_plane_host::deposed_answered(answer);
    riffdb_service::ServiceHealthHooks::fail_authoritative_readiness(
        &graph.routing,
        riffdb_service::AuthoritativeReadinessFailure::CoordinatorFenced,
    );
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
            tls: Some(
                TlsClientConfig::new(
                    CanonicalHttpsEndpoint::parse("https://primary.example:7443").unwrap(),
                    ProtectedFilePath::new(PathBuf::from("/etc/riffdb/ca.pem")).unwrap(),
                    TlsServerIdentity::parse("primary.example").unwrap(),
                    Duration::from_secs(5),
                    Duration::from_secs(30),
                    NonZeroU32::MIN,
                    NonZeroU32::MIN,
                )
                .unwrap(),
            ),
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
