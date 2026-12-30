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
pub(crate) struct RunningFollowerGeneration {
    alias: riffdb_types::DatabaseAlias,
    worker: RunningFollowerReceiver,
    service: crate::process_graph::RunningFollowerService,
    metrics_registration: Option<crate::telemetry_exporter::DatabaseMetricsRegistrationGuard>,
}
impl RunningFollowerGeneration {
    pub(super) fn is_available(&self) -> bool {
        self.service.is_available()
    }
    pub(crate) fn update_storage_quota(&self, max_storage_bytes: Option<u64>) {
        if let Some(guard) = &self.metrics_registration {
            guard.update_storage_quota(max_storage_bytes);
        }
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
        let alias = self.alias;
        let worker = self.worker;
        let service = self.service;
        crate::seam_node_state::scope_database(alias, async move {
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::release_crossing_at_stop();
            let worker = match worker.shutdown().await {
                // A receiver that ended to cross its designee's anchor in place,
                // or to rebuild under it, kept its store and asked its generation
                // to restart. A stop that wins over that restart is clean: the
                // next start opens at the same point and is answered the same
                // way (ADR-0410 decision 2, Amendment 5 decision 3).
                Err(
                    ReplicationFailure::Source(
                        riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
                    )
                    | ReplicationFailure::BehindForkAnchor
                    | ReplicationFailure::TruncateSuffix,
                ) if crate::control_plane_host::fork_crossing_requested() => Ok(()),
                ended => ended.map_err(DaemonError::Replication),
            };
            let service = service
                .shutdown()
                .await
                .map_err(|error| DaemonError::Replication(storage(error)));
            worker.and(service)
        })
        .await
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
    crate::seam_node_state::scope_database(
        database.alias().clone(),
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
            (None, ProbeRounds::UntilDecided),
            None,
        ),
    )
    .await
}

/// How [`start_online`] handles transient retryable peer/source refusals.
/// Local reopening, fork crossing, and sibling rebuilds are bounded by
/// `BootstrapReceiverJobs` (`LIFETIME`) and cooperative cancellation, never
/// by a short wall-clock cutoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OnlineStartRetry {
    /// One attempt: transient refusals return immediately to the daemon
    /// supervisor's own `RetryFollowerRestart` backoff loop.
    SingleAttempt,
    /// Retry transient peer-open refusals up to `Duration` of retry budget
    /// without cutting off in-progress local reopening or rebuild work.
    BoundedPeerRetry(Duration),
}

/// Online in-place start for a freshly demoted primary attaching to its
/// successor (`ADR-0353`) or a control-plane follower restarting across a
/// `Fork` anchor or sibling rebuild (`ADR-0410`).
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
    retry_policy: OnlineStartRetry,
) -> Result<RunningFollowerGeneration, DaemonError> {
    crate::seam_node_state::scope_database(database.alias().clone(), async move {
        // A deposed primary's probe is bounded on its own, by one probe, and
        // never by a short wall-clock cutoff: an undecided probe is `Unavailable`,
        // which the caller retries at its own bounded backoff without failing the
        // generation (ADR-0410 Amendment 9 decision 2).
        let source = database.follower().ok_or(DaemonError::Config(
            ServerConfigError::InvalidFollowerConfiguration,
        ))?;
        let settled = if fs::symlink_metadata(database.database_path()).is_ok_and(|m| m.is_file()) {
            settle_deposed_primary(
                &maintenance_storage,
                database.database_path(),
                source,
                ProbeRounds::Once,
            )
            .await
            .map_err(DaemonError::Replication)?
        } else {
            None
        };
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
            (settled, ProbeRounds::Once),
            Some(retry_policy),
        )
        .await
        .and_then(|opt| opt.ok_or(DaemonError::Replication(ReplicationFailure::Unavailable)))
    })
    .await
}

/// Whether a follower generation's runtime start that failed with `failure`
/// is retried rather than left failed: a source unavailable for now, or a
/// deposed primary's probe that decided nothing yet (ADR-0410 Amendment 9
/// decision 2).
///
/// Under a control plane a source's stale-epoch refusal is retried too: the
/// member is behind its source's epoch step, or its vote is ahead of a
/// source that has not stepped or been replaced yet, which the plane's next
/// designation resolves; a running receiver reconnects on it the same way
/// (CPC-027). The stall is reported (`RDB-LOG-0309`) while it lasts.
pub(super) fn start_retried(failure: ReplicationFailure) -> bool {
    matches!(
        failure,
        ReplicationFailure::Unavailable
            | ReplicationFailure::NotMember
            | ReplicationFailure::NotDesignee(_)
            | ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable)
    ) || (crate::control_plane_host::hosted()
        && failure
            == ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::StaleEpoch))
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
    (mut settled, rounds): (Option<DeposedSettled>, ProbeRounds),
    online_retry: Option<OnlineStartRetry>,
) -> Result<Option<RunningFollowerGeneration>, DaemonError> {
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::arm_crossing_hold();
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
        let connect_limit = match online_retry {
            Some(OnlineStartRetry::BoundedPeerRetry(limit)) => limit,
            _ => Duration::from_secs(30),
        };
        riffdb_commit::seam_ports::timeout(connect_limit, follower_peer(source.clone()))
            .await
            .map_err(|_| DaemonError::Replication(ReplicationFailure::Unavailable))?
            .map_err(DaemonError::Replication)?
    };
    let retry_deadline = match online_retry {
        Some(OnlineStartRetry::BoundedPeerRetry(limit)) => {
            Some(riffdb_commit::seam_ports::now() + limit)
        }
        _ => None,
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
            let repository = riffdb_commit::seam_ports::spawn_blocking(move || {
                RedbBootstrapReceiverRepository::open(&root)
            })
            .await
            .map_err(|_| DaemonError::Replication(ReplicationFailure::Unavailable))?
            .map_err(|error| DaemonError::Replication(storage(error)))?;
            let jobs = BootstrapReceiverJobs::from_repository(repository.clone())
                .with_storage_profiles(
                    config.redb_commit_profile(),
                    database.limits().extent_profile(),
                )
                .with_cache_profile(database.limits().cache_profile());
            let opening = open_managed_with_maintenance(
                &jobs,
                repository,
                target_peer.as_ref(),
                database.database_path().to_path_buf(),
                inputs.clone(),
                source,
                Some(&maintenance_storage),
                store_instance,
                (settled.take(), rounds),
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
            let retried =
                matches!(&error, DaemonError::Replication(failure) if start_retried(*failure));
            if !retried {
                // Terminal startup refusals (`BootstrapNotPermitted`,
                // `AuthorizationDenied`, `UnsupportedFormat`,
                // `UnsupportedCatalog`) are reported at once (`RDB-LOG-0309`,
                // `retry=false`), not retried, and the start ends (ADR-0410
                // Amendment 3 decision 6, ADR-0380 decision 19, REP-010).
                if let DaemonError::Replication(failure) = error {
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
            if online_retry == Some(OnlineStartRetry::SingleAttempt)
                || retry_deadline
                    .is_some_and(|deadline| riffdb_commit::seam_ports::now() >= deadline)
            {
                return Err(error);
            }
            if let DaemonError::Replication(ReplicationFailure::NotDesignee(hint)) = error {
                hints.push(hint);
            }
            if let DaemonError::Replication(failure) = error {
                // Keep a designee's specific refusal (e.g. `Unavailable`,
                // `NotMember`, `StaleEpoch`) visible in `RDB-LOG-0309` rather
                // than letting a follower's subsequent `NotDesignee` in the
                // same round overwrite it.
                if latest.is_none()
                    || !matches!(failure, ReplicationFailure::NotDesignee(_))
                    || matches!(latest, Some(ReplicationFailure::NotDesignee(_)))
                {
                    latest = Some(failure);
                }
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
                () = riffdb_commit::seam_ports::sleep(retry) => {}
            }
        } else {
            riffdb_commit::seam_ports::sleep(retry).await;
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
        Some(database.database_path().to_path_buf()),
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
    let follower_disk_paths = crate::config::DatabaseDiskPaths::new(
        database.database_path().to_path_buf(),
        database.projections_root().to_path_buf(),
        database
            .effective_outbox()
            .and_then(|outbox| outbox.directory().map(std::path::Path::to_path_buf)),
        Some(database.backup_root().to_path_buf()),
    );
    let metrics_registration = crate::telemetry_exporter::register_follower_database(
        crate::telemetry_exporter::DatabaseMetricsDescriptor {
            alias: database.alias().clone(),
            role: crate::telemetry_exporter::DatabaseServingRole::Follower,
            disk_paths: follower_disk_paths,
            max_storage_bytes: database
                .limits()
                .max_storage_bytes()
                .map(std::num::NonZeroU64::get),
            observability: None,
        },
        config.metrics_listen_address(),
    );
    match RunningFollowerReceiver::start_with_routing(receiver, peer, routing) {
        Ok(worker) => Ok(Some(RunningFollowerGeneration {
            alias: database.alias().clone(),
            worker,
            service,
            metrics_registration,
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
    let path = source.credential.as_path().to_path_buf();
    let credential = riffdb_commit::seam_ports::spawn_blocking(move || {
        riffdb_auth::load_capability_token_file(&path)
    })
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
        let credential = riffdb_commit::seam_ports::spawn_blocking(move || {
            riffdb_auth::load_capability_token_file(&path)
        })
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
    ) -> riffdb_service::ReplicationFuture<'_, riffdb_service::PrimaryFenceSourceEvidenceV2> {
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
        (None, ProbeRounds::UntilDecided),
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
    (settled, rounds): (Option<DeposedSettled>, ProbeRounds),
) -> Result<FollowerReceiver, ReplicationFailure> {
    let probe_path = path.clone();
    let exists =
        riffdb_commit::seam_ports::spawn_blocking(move || match fs::symlink_metadata(probe_path) {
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
    let mut suffix_receipt = None;
    let mut abandoned_cutover_marker = None;
    let settled = match settled {
        Some(settled) => Some(settled),
        None => match maintenance_storage {
            Some(maint) if exists => settle_deposed_primary(maint, &path, source, rounds).await?,
            _ => None,
        },
    };
    if let Some(DeposedSettled { primary, start }) = settled {
        match start {
            DeposedStart::Converted(converted) => {
                // ADR-0380 decision 16: a deposed primary re-attaching as a
                // prefix discards its source online-migration stage, proposal
                // sidecar, and non-terminal receipt before streaming as a
                // follower.
                if let Some(maint) = maintenance_storage.cloned() {
                    let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
                        if let Ok(slot) = maint.read()
                            && let Ok(owner) = slot.ordinary_ref()
                        {
                            let _ = owner.discard_all_online_contract_migration_state();
                        }
                    })
                    .await;
                }
                lineage = converted;
            }
            DeposedStart::Rebuild(receipt) => {
                lineage = primary.lineage();
                rebuilding = Some(primary);
                rebuilding_primary = true;
                suffix_receipt = receipt;
            }
        }
    } else if exists
        && crate::control_plane_host::hosted()
        && let Some(maint) = maintenance_storage
        && crate::replication_role_state::suffix_intent_path(&path, &source.database).exists()
    {
        // A suffix discard killed either before or after its swap
        // (ADR-0410 Amendment 8 decision 5, Amendment 10 decision 5).
        // If this closed follower store still ends at the intent's
        // pre-swap `(predecessor_incarnation, range_end)`, the swap has not
        // happened yet and we resume the sibling rebuild under the receipt.
        // Otherwise the store has already re-attached (in place or by swap),
        // so the stale intent is removed and the follower reopens cleanly.
        let local = local_follower_history(maint).await?;
        let (intent_path, intent_alias) = (path.clone(), source.database.clone());
        let intent = riffdb_commit::seam_ports::spawn_blocking(move || {
            crate::replication_role_state::load_verified_suffix_intent(&intent_path, &intent_alias)
        })
        .await
        .map_err(|_| ReplicationFailure::Unavailable)?
        .map_err(|_| ReplicationFailure::Unavailable)?;
        let matching_local = local.zip(intent).and_then(|(local, intent)| {
            let same_tail = local.lineage().history_incarnation() == intent.predecessor_incarnation
                && local.tail().sequence().get() == intent.range_end_sequence
                && crate::replication_role_state::format_hex(&local.tail().history_hash())
                    == intent.range_end_history_hash;
            same_tail.then_some((local, intent))
        });
        if let Some((local, intent)) = matching_local {
            let corrupt = || {
                ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::CorruptHistory)
            };
            let fork_sequence =
                riffdb_storage_api::ChangelogTransactionSequence::new(intent.fork_point_sequence)
                    .ok_or_else(corrupt)?;
            let fork_hash = parse_hex_32(&intent.fork_point_history_hash).ok_or_else(corrupt)?;
            if local.tail().sequence() < fork_sequence {
                return Err(corrupt());
            }
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(&format!(
                "suffix-resume\t{:?}",
                intent.path
            ));
            lineage = local.lineage();
            rebuilding = Some(local);
            suffix_receipt = Some((fork_sequence, fork_hash, local.tail()));
            let marker_path = path.clone();
            if let Ok(Ok(Some(marker))) = riffdb_commit::seam_ports::spawn_blocking(move || {
                riffdb_storage_redb::read_active_follower_prepared_marker(&marker_path)
            })
            .await
                && local.lineage() == marker.lineage()
                && local.tail() == marker.cutover().position()
            {
                abandoned_cutover_marker = Some(marker.operation_id());
            }
        } else {
            // A crossing a receiver asked for before the kill is not attempted
            // here, so it is cleared: left requested, it would let a later stop
            // pass a genuine `FOREIGN_LINEAGE` as a crossing's clean end.
            let _ = crate::control_plane_host::take_fork_crossing();
            remove_suffix_intent(&path, &source.database).await?;
            if let Some(local) = local {
                let maint_cleanup = maint.clone();
                let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
                    if let Ok(mut slot) = maint_cleanup.write()
                        && let Ok(mut owner) = slot.ordinary_mut()
                    {
                        let _ = owner.clear_prior_primary_promotion_receipts();
                        let _ = owner
                            .ordinary_ref()
                            .discard_all_online_contract_migration_state();
                    }
                })
                .await;
                lineage = local.lineage();
            }
        }
    } else if exists
        && crate::control_plane_host::hosted()
        && let Some(maint) = maintenance_storage
    {
        // A receiver sent a designee's `Fork` anchor alone asked for this
        // start to cross it in place (ADR-0410 decision 2) before the store
        // reopens. The designee's answer decides: crossed, behind its anchor
        // (rebuild), foreign (terminal) or unavailable (retried by the next
        // anchor it sends) (Amendment 5 decision 3).
        if crate::control_plane_host::take_fork_crossing() {
            let outcome = try_cross_fork_anchor(maint, peer, &repository, &path).await;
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
            // store is a prefix of the designee's history or covered by the
            // designee's suffix receipt (ADR-0410 decision 3, Amendment 8
            // decision 5).
            if crate::control_plane_host::rebuild_pending() {
                rebuilding = Some(local);
                // ADR-0380 decision 14: capture any abandoned silent-at-`C`
                // marker so it is discarded once the sibling store swaps in.
                let marker_path = path.clone();
                if let Ok(Ok(Some(marker))) = riffdb_commit::seam_ports::spawn_blocking(move || {
                    riffdb_storage_redb::read_active_follower_prepared_marker(&marker_path)
                })
                .await
                    && local.lineage() == marker.lineage()
                    && local.tail() == marker.cutover().position()
                {
                    abandoned_cutover_marker = Some(marker.operation_id());
                }
                if crate::control_plane_host::suffix_truncation_pending() {
                    // ADR-0410 Amendment 8 decision 5: on `TRUNCATE_SUFFIX`,
                    // compute the receipt key from this member's state and its
                    // applied `Fork` designation's anchor, persist the sibling
                    // suffix intent, and rebuild under that receipt.
                    let Some((node, fork_incarnation, fork_sequence, fork_hash)) =
                        crate::control_plane_host::applied_fork_anchor()
                    else {
                        return Err(ReplicationFailure::Unavailable);
                    };
                    if local.lineage().history_incarnation() == fork_incarnation
                        && local.tail().sequence() > fork_sequence
                    {
                        let intent = crate::replication_role_state::PersistedSuffixIntentV1 {
                            path: crate::replication_role_state::SuffixDiscardPathV1::Sibling,
                            node_id: node.get(),
                            predecessor_incarnation: local.lineage().history_incarnation(),
                            fork_point_sequence: fork_sequence.get(),
                            fork_point_history_hash: crate::replication_role_state::format_hex(
                                &fork_hash,
                            ),
                            range_end_sequence: local.tail().sequence().get(),
                            range_end_history_hash: crate::replication_role_state::format_hex(
                                &local.tail().history_hash(),
                            ),
                        };
                        let (store, alias) = (path.clone(), source.database.clone());
                        riffdb_commit::seam_ports::spawn_blocking(move || {
                            crate::replication_role_state::persist_suffix_intent(
                                &store, &alias, &intent,
                            )
                        })
                        .await
                        .map_err(|_| ReplicationFailure::Unavailable)?
                        .map_err(|_| ReplicationFailure::Unavailable)?;
                        #[cfg(feature = "test-fixtures")]
                        crate::control_plane_host::fixture::observe("suffix-intent\tSibling");
                        suffix_edge("intent");
                        suffix_receipt = Some((fork_sequence, fork_hash, local.tail()));
                    }
                }
            }
        }
    }
    if let Some(local) = rebuilding {
        // Defense in depth: if a deposed primary still carries an unretired
        // pre-promotion bootstrap transfer from an incarnation strictly older
        // than its own primary history, discard it so `connect_managed` starts
        // a fresh rebuild rather than rejecting the obsolete manifest as
        // `ForeignLineage`.
        if rebuilding_primary {
            let repo = repository.clone();
            let local_incarnation = local.lineage().history_incarnation();
            let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
                if let Ok(Some(stage)) = repo.recover_transfer()
                    && stage
                        .progress()
                        .manifest()
                        .fence()
                        .history()
                        .lineage()
                        .history_incarnation()
                        < local_incarnation
                {
                    let _ = repo.discard_transfer(stage);
                }
            })
            .await;
        }
        let intent_path = path.clone();
        let rebuilt = rebuild_from_designee(
            jobs,
            peer,
            path,
            inputs,
            source,
            (local, rebuilding_primary, suffix_receipt),
            store_instance,
        )
        .await;
        // A rebuild under a suffix receipt removes its intent once swapped
        // in (ADR-0410 Amendment 8 decision 5).
        if rebuilt.is_ok() && suffix_receipt.is_some() {
            remove_suffix_intent(&intent_path, &source.database).await?;
        }
        // ADR-0380 decision 14: remove an abandoned unheld-cutover marker once
        // sibling-store truncation has swapped in the designee's history.
        if rebuilt.is_ok()
            && let Some(op_id) = abandoned_cutover_marker
        {
            let marker_db = intent_path.clone();
            let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
                riffdb_storage_redb::discard_follower_prepared_marker(&marker_db, op_id)
            })
            .await;
        }
        // ADR-0380 decision 14 & prior-epoch promotion receipt cleanup: a
        // deposed primary that re-attaches via sibling-store rebuild clears
        // prior-epoch external promotion receipts (mirroring in-place demotion)
        // and discards its online-migration receipts, sidecars, and stages.
        if rebuilt.is_ok()
            && rebuilding_primary
            && let Some(maint) = maintenance_storage.cloned()
        {
            let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
                if let Ok(mut slot) = maint.write()
                    && let Ok(mut owner) = slot.ordinary_mut()
                {
                    let _ = owner.clear_prior_primary_promotion_receipts();
                    let _ = owner
                        .ordinary_ref()
                        .discard_all_online_contract_migration_state();
                }
            })
            .await;
        }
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
                let recoverable = riffdb_commit::seam_ports::spawn_blocking(move || {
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
    let transfer_started = riffdb_commit::seam_ports::now();
    let mut transfer = jobs.connect_managed(peer, request).await?;
    let pages = transfer.progress()?.manifest().page_count();
    let mut transfer_commits = 0_u64;
    while !transfer.receive_batch(256).await? {
        transfer_commits = transfer_commits.saturating_add(1);
    }
    let transfer_ms = u64::try_from(transfer_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let materialize_started = riffdb_commit::seam_ports::now();
    let mut build = transfer
        .finish()?
        .materialize_managed(inputs, store_instance)
        .await
        .map_err(storage)?;
    let mut materialize_commits = 0_u64;
    let mut rebuild_started = None;
    loop {
        let was_copying = build.is_copying();
        let done = build.advance_batch(512).await.map_err(storage)?;
        if was_copying {
            materialize_commits = materialize_commits.saturating_add(1);
            if !build.is_copying() {
                rebuild_started = Some(riffdb_commit::seam_ports::now());
            }
        }
        if done {
            break;
        }
    }
    let now = riffdb_commit::seam_ports::now();
    let materialize_ms = u64::try_from(
        rebuild_started
            .unwrap_or(now)
            .saturating_duration_since(materialize_started)
            .as_millis(),
    )
    .unwrap_or(u64::MAX);
    let rebuild_ms = rebuild_started.map_or(0, |s| {
        u64::try_from(now.saturating_duration_since(s).as_millis()).unwrap_or(u64::MAX)
    });
    let activate_started = riffdb_commit::seam_ports::now();
    let follower = build.publish_and_follow(path).await.map_err(storage)?;
    let activate_ms = u64::try_from(activate_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    crate::operational_logging::diagnostics::emit(
        crate::operational_logging::diagnostics::Diagnostic::BootstrapReceiver {
            pages,
            transfer_commits,
            materialize_commits,
            transfer_ms,
            materialize_ms,
            rebuild_ms,
            activate_ms,
        },
    );
    Ok(follower)
}
/// The fork point `(sequence, history_hash)` and range end of a designee's
/// `DiscardSuffix` receipt (`ADR-0410` Amendment 8 decision 5).
type SuffixReceiptRange = (
    riffdb_storage_api::ChangelogTransactionSequence,
    [u8; 32],
    riffdb_storage_api::ChangelogHistoryPointV3,
);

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
    (local, primary, receipt): (
        riffdb_storage_api::ChangelogHistoryStateV3,
        bool,
        Option<SuffixReceiptRange>,
    ),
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
    let transfer_started = riffdb_commit::seam_ports::now();
    let mut transfer = jobs.connect_managed(peer, request).await.map_err(failed)?;
    let pages = transfer.progress().map_err(failed)?.manifest().page_count();
    let mut transfer_commits = 0_u64;
    while !transfer.receive_batch(256).await.map_err(failed)? {
        transfer_commits = transfer_commits.saturating_add(1);
    }
    let transfer_ms = u64::try_from(transfer_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let materialize_started = riffdb_commit::seam_ports::now();
    let build = transfer
        .finish()
        .map_err(failed)?
        .materialize_managed(inputs, store_instance)
        .await
        .map_err(|error| failed(storage(error)))?;
    let build = if primary {
        build.rebuilding_over_primary(local)
    } else {
        build.rebuilding_over(local)
    };
    let mut build = match receipt {
        Some((fork_sequence, fork_hash, range_end)) => {
            build.under_suffix_receipt(fork_sequence, fork_hash, range_end)
        }
        None => build,
    };
    let mut materialize_commits = 0_u64;
    let mut rebuild_started = None;
    loop {
        let was_copying = build.is_copying();
        let done = build
            .advance_batch(512)
            .await
            .map_err(|error| failed(storage(error)))?;
        if was_copying {
            materialize_commits = materialize_commits.saturating_add(1);
            if !build.is_copying() {
                rebuild_started = Some(riffdb_commit::seam_ports::now());
            }
        }
        if done {
            break;
        }
    }
    let now = riffdb_commit::seam_ports::now();
    let materialize_ms = u64::try_from(
        rebuild_started
            .unwrap_or(now)
            .saturating_duration_since(materialize_started)
            .as_millis(),
    )
    .unwrap_or(u64::MAX);
    let rebuild_ms = rebuild_started.map_or(0, |s| {
        u64::try_from(now.saturating_duration_since(s).as_millis()).unwrap_or(u64::MAX)
    });
    if !build
        .rebuilds_a_prefix()
        .await
        .map_err(|error| failed(storage(error)))?
    {
        return Err(RebuildFailure::NotAPrefix);
    }
    // Remove any stale `replication-role-state-v1.json` from the replaced
    // store before swapping in the sibling store (which carries a fresh
    // `store_instance_id`). Under a control plane the control store governs
    // this member's role if a crash occurs before the swap, and removing it
    // first eliminates any crash window where the swapped store sits beside a
    // role state bound to the old `store_instance_id`.
    remove_role_state(&path, &source.database)
        .await
        .map_err(failed)?;
    let activate_started = riffdb_commit::seam_ports::now();
    let follower = build
        .publish_and_follow(path)
        .await
        .map_err(|error| failed(storage(error)))?;
    let activate_ms = u64::try_from(activate_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    crate::operational_logging::diagnostics::emit(
        crate::operational_logging::diagnostics::Diagnostic::BootstrapReceiver {
            pages,
            transfer_commits,
            materialize_commits,
            transfer_ms,
            materialize_ms,
            rebuild_ms,
            activate_ms,
        },
    );
    Ok(follower)
}

async fn remove_role_state(
    path: &std::path::Path,
    alias: &riffdb_types::DatabaseAlias,
) -> Result<(), ReplicationFailure> {
    let (store, alias) = (path.to_path_buf(), alias.clone());
    riffdb_commit::seam_ports::spawn_blocking(move || {
        crate::replication_role_state::remove_role_state(&store, &alias)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_| ReplicationFailure::Unavailable)
}

fn storage(error: StorageError) -> ReplicationFailure {
    ReplicationFailure::Source(riffdb_storage_api::ChangelogCursorErrorV3::from(error).into())
}

/// The attached follower history of the store, if it is one.
async fn local_follower_history(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, ReplicationFailure> {
    let maint_read = maintenance_storage.clone();
    riffdb_commit::seam_ports::spawn_blocking(move || {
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
    let read = riffdb_commit::seam_ports::spawn_blocking(move || {
        let slot = maint_read.read().map_err(|_| "slot".to_owned())?;
        let owner = slot
            .ordinary_ref()
            .map_err(|error| format!("ordinary:{:?}", error.kind()))?;
        owner
            .recover_primary_history_state()
            .map_err(|error| format!("recover:{:?}", error.kind()))
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?;
    #[cfg(feature = "test-fixtures")]
    if let Err(error) = &read {
        crate::control_plane_host::fixture::observe(&format!("primary-history-unread\t{error}"));
    }
    // An unreadable store is retried, never taken for a follower's.
    read.map_err(|_| ReplicationFailure::Unavailable)
}

/// Converts a deposed primary's closed store across the designee's `Fork`
/// anchor in one durable transaction (ADR-0410 Amendment 9 decision 3); the
/// store checks the anchor and its own tail again. True once converted.
async fn convert_deposed_primary(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    anchor: Vec<u8>,
    range_end: Option<riffdb_storage_api::ChangelogHistoryPointV3>,
) -> Result<riffdb_storage_api::ChangelogLineageV3, riffdb_storage_api::StorageErrorKind> {
    use riffdb_storage_api::StorageErrorKind;
    let maint_write = maintenance_storage.clone();
    riffdb_commit::seam_ports::spawn_blocking(move || {
        let _custody = maint_write
            .acquire_custody_blocking(riffdb_service::MaintenanceBusyV1::startup_or_recovery());
        let mut slot = maint_write
            .write()
            .map_err(|_| StorageErrorKind::Unavailable)?;
        let mut owner = slot
            .ordinary_mut()
            .map_err(|_| StorageErrorKind::Unavailable)?;
        owner
            .demote_primary_across_fork_anchor(&anchor, range_end)
            .map_err(|error| error.kind())
    })
    .await
    .map_err(|_| StorageErrorKind::Unavailable)?
}

/// A deposed primary's closed store, and what its designee decided for it.
pub(super) struct DeposedSettled {
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
    start: DeposedStart,
}

/// Decides the start of a deposed primary's closed store by its designee's
/// answer, before anything is written to it (ADR-0410 Amendment 9 decisions
/// 2 to 4, Amendment 10). `Ok(None)` when no control plane hosts this node or
/// the store is not a closed primary store; `Unavailable` when `rounds`
/// probes decided nothing, which the caller retries.
async fn settle_deposed_primary(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    path: &std::path::Path,
    source: &FollowerSourceConfig,
    rounds: ProbeRounds,
) -> Result<Option<DeposedSettled>, ReplicationFailure> {
    if !crate::control_plane_host::hosted() {
        return Ok(None);
    }
    let _ = crate::control_plane_host::take_deposed_restart();
    if local_follower_history(maintenance_storage).await?.is_some() {
        return Ok(None);
    }
    let Some(primary) = local_primary_history(maintenance_storage).await? else {
        return Ok(None);
    };
    // A primary store has nothing of a conversion to retire: a marker left
    // by one killed before its commit is stale, and is removed before this
    // start decides anything, so no later start retires a follower's own
    // journal under it (ADR-0410 Amendment 9 decision 3).
    let marked = (path.to_path_buf(), source.database.clone());
    riffdb_commit::seam_ports::spawn_blocking(move || {
        crate::replication_role_state::remove_conversion_marker(&marked.0, &marked.1)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_| ReplicationFailure::Unavailable)?;
    match deposed_primary_start(maintenance_storage, path, source, primary, rounds).await? {
        Some(start) => Ok(Some(DeposedSettled { primary, start })),
        None => Err(ReplicationFailure::Unavailable),
    }
}

/// What a deposed primary's follower start does with its store once its
/// designee decided.
enum DeposedStart {
    /// Converted in place into a follower attached at the anchor, under
    /// this lineage (ADR-0410 Amendment 9 decision 3, Amendment 10 decision
    /// 3).
    Converted(riffdb_storage_api::ChangelogLineageV3),
    /// Rebuilt from the designee over the primary store (Amendment 9
    /// decision 4), under the suffix receipt's fork point and range end
    /// when it names one (Amendment 8 decision 5).
    Rebuild(Option<SuffixReceiptRange>),
}

/// Exits the process at a named step of a suffix discard when a test asks
/// for it (`RIFFDB_SUFFIX_DISCARD_CRASH_EDGE`); never outside test fixtures.
fn suffix_edge(_name: &str) {
    #[cfg(feature = "test-fixtures")]
    if std::env::var("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE")
        .ok()
        .as_deref()
        == Some(_name)
    {
        std::process::exit(91);
    }
}

/// Probes the designee with a follower open of the closed primary store's
/// own lineage and tail under its membership hold, retrying at a bounded
/// backoff until an answer decides (ADR-0410 Amendment 9 decisions 2 to 5).
/// The store is not written before the answer, and every probe names the
/// same tail (Amendment 10 decision 1). The anchor alone converts it in one
/// durable transaction; `BEHIND_FORK_ANCHOR` rebuilds it; `TRUNCATE_SUFFIX`
/// discards the receipt's range under a durable intent, in place when every
/// frame in it is source-only and by a rebuild otherwise (Amendment 8
/// decision 5, Amendment 10 decisions 3 and 4); `HISTORY_DIVERGED` keeps the
/// store and reopens with backoff; `FOREIGN_LINEAGE` is terminal with the
/// store kept. A start that finds an intent resumes it (Amendment 10
/// decision 5).
async fn deposed_primary_start(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    path: &std::path::Path,
    source: &FollowerSourceConfig,
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
    rounds: ProbeRounds,
) -> Result<Option<DeposedStart>, ReplicationFailure> {
    use crate::replication_role_state::SuffixDiscardPathV1 as Path;
    let alias = &source.database;
    let intent = crate::replication_role_state::load_verified_suffix_intent(path, alias)
        .map_err(|_| ReplicationFailure::Unavailable)?;
    if let Some(intent) = intent {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!("suffix-resume\t{:?}", intent.path));
        let (fork_point, range_end) = intent_points(maintenance_storage, &intent, primary).await?;
        return match intent.path {
            Path::InPlace => {
                discard_in_place(
                    maintenance_storage,
                    path,
                    source,
                    primary,
                    fork_point,
                    rounds,
                )
                .await
            }
            Path::Sibling => Ok(Some(DeposedStart::Rebuild(Some((
                fork_point.sequence(),
                fork_point.history_hash(),
                range_end,
            ))))),
        };
    }
    let mut retry = DEPOSED_PROBE_INITIAL;
    loop {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!(
            "deposed-probe\t{}\t{}",
            primary.tail().sequence().get(),
            primary
                .tail()
                .history_hash()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ));
        match probe_designee(source, (primary.lineage(), primary.tail())).await {
            DeposedProbe::Cross(anchor) => {
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("deposed-answer\tanchor");
                return convert(maintenance_storage, path, &source.database, anchor, None)
                    .await
                    .map(Some);
            }
            DeposedProbe::Behind => {
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("deposed-answer\tbehind");
                return Ok(Some(DeposedStart::Rebuild(None)));
            }
            DeposedProbe::Truncate => {
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("deposed-answer\ttruncate");
                suffix_edge("receipt");
                let truncated = truncate(maintenance_storage, path, source, primary, rounds).await;
                #[cfg(feature = "test-fixtures")]
                if let Err(error) = &truncated {
                    crate::control_plane_host::fixture::observe(&format!(
                        "truncate-failed\t{error:?}"
                    ));
                }
                if let Some(decided) = truncated? {
                    return Ok(Some(decided));
                }
            }
            DeposedProbe::Diverged => {
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("deposed-answer\tdiverged");
                // ADR-0380 decision 16: a deposed primary killed in `Proposed`
                // at `P` whose crash restart wrote `DirtyActivation` at
                // `P + 1` collides at the exact sequence of a prepared
                // designee's `C = P + 1`, so the designee answers `Diverged`.
                // Only when our active proposal sidecar matches the fork anchor
                // `C` and our store retains exact predecessor `P`, truncate
                // through the sibling-store path; genuine divergence stays
                // fail-closed.
                if let Some((_, fork_sequence, fork_hash)) =
                    crate::control_plane_host::deposed_fork_point()
                    && read_proposed_cutover_fork_point(
                        maintenance_storage,
                        fork_sequence,
                        fork_hash,
                    )
                    .await?
                    .is_some()
                    && let Some(decided) =
                        truncate(maintenance_storage, path, source, primary, rounds).await?
                {
                    return Ok(Some(decided));
                }
            }
            DeposedProbe::Foreign => {
                return Err(ReplicationFailure::Source(
                    riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
                ));
            }
            DeposedProbe::Retry => {}
        }
        if rounds == ProbeRounds::Once {
            return Ok(None);
        }
        riffdb_commit::seam_ports::sleep(retry).await;
        retry = retry.saturating_mul(2).min(DEPOSED_PROBE_MAXIMUM);
    }
}

/// How many probes one deposed start sends before it returns undecided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProbeRounds {
    /// Until an answer decides, at a bounded backoff: the process start,
    /// which a shutdown signal cancels.
    UntilDecided,
    /// One probe: a runtime restart, whose caller retries an undecided
    /// start at its own bounded backoff without holding the server loop
    /// (ADR-0410 Amendment 9 decision 2).
    Once,
}

/// On `TRUNCATE_SUFFIX`: computes the receipt's key from this node's own
/// state (its node id, its incarnation and tail, and T from its applied
/// `Fork` designation's anchor), reads its own frames from T + 1 to its
/// tail, writes the intent naming the key and the path, and discards the
/// range by it (ADR-0410 Amendment 8 decision 5, Amendment 10 decisions 3
/// and 4). `None` when the key cannot be computed yet, so the probe retries.
async fn truncate(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    path: &std::path::Path,
    source: &FollowerSourceConfig,
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
    rounds: ProbeRounds,
) -> Result<Option<DeposedStart>, ReplicationFailure> {
    use crate::replication_role_state::SuffixDiscardPathV1 as Path;
    let Some((node, fork_sequence, fork_hash)) = crate::control_plane_host::deposed_fork_point()
    else {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe("deposed-fork-point-unknown");
        return Ok(None);
    };
    // A store past T chains its tail to T (Amendment 8 decision 1): one that
    // is not past T, or holds another frame at T's sequence, contradicts the
    // receipt, and nothing is written.
    let corrupt =
        || ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::CorruptHistory);
    let direct_suffix = read_primary_suffix(maintenance_storage, fork_sequence).await?;
    let (fork_point, discard) = if let Some(suffix) = direct_suffix
        && let Some(fork_point) = suffix
            .fork_point
            .filter(|point| point.history_hash() == fork_hash)
    {
        if suffix.source_only() && suffix.tail != primary.tail() {
            return Err(corrupt());
        }
        // Names the first frame that sends the range to a sibling rebuild.
        #[cfg(feature = "test-fixtures")]
        if let Some(attribution) = suffix.first_not_source_only {
            crate::control_plane_host::fixture::observe(&format!(
                "suffix-not-source-only\t{attribution:?}\t{}\t{}",
                suffix.tail.sequence().get(),
                fork_point.sequence().get()
            ));
        }
        let discard = if suffix.source_only() {
            Path::InPlace
        } else {
            Path::Sibling
        };
        (fork_point, discard)
    } else if let Some(fork_point) =
        read_proposed_cutover_fork_point(maintenance_storage, fork_sequence, fork_hash).await?
    {
        // ADR-0380 decision 16: a deposed primary killed in `Proposed`/`Activating`
        // at `P` whose crash restart wrote control-only frames (`DirtyActivation`/
        // `Fence`) at `P + 1` while a prepared follower forked at `C = P + 1` has
        // no application divergence past `P` and rebuilds cleanly via sibling store.
        (fork_point, Path::Sibling)
    } else {
        return Err(corrupt());
    };
    let intent = crate::replication_role_state::PersistedSuffixIntentV1 {
        path: discard,
        node_id: node.get(),
        predecessor_incarnation: primary.lineage().history_incarnation(),
        fork_point_sequence: fork_point.sequence().get(),
        fork_point_history_hash: crate::replication_role_state::format_hex(
            &fork_point.history_hash(),
        ),
        range_end_sequence: primary.tail().sequence().get(),
        range_end_history_hash: crate::replication_role_state::format_hex(
            &primary.tail().history_hash(),
        ),
    };
    let (store, alias) = (path.to_path_buf(), source.database.clone());
    riffdb_commit::seam_ports::spawn_blocking(move || {
        crate::replication_role_state::persist_suffix_intent(&store, &alias, &intent)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_error| {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!(
            "suffix-intent-unwritten\t{_error:?}"
        ));
        ReplicationFailure::Unavailable
    })?;
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe(&format!("suffix-intent\t{discard:?}"));
    suffix_edge("intent");
    match discard {
        Path::InPlace => {
            discard_in_place(
                maintenance_storage,
                path,
                source,
                primary,
                fork_point,
                rounds,
            )
            .await
        }
        Path::Sibling => Ok(Some(DeposedStart::Rebuild(Some((
            fork_point.sequence(),
            fork_point.history_hash(),
            primary.tail(),
        ))))),
    }
}

/// The fork point and range end an intent names, checked against the store:
/// a primary store must still end exactly at the range end.
async fn intent_points(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    intent: &crate::replication_role_state::PersistedSuffixIntentV1,
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
) -> Result<
    (
        riffdb_storage_api::ChangelogHistoryPointV3,
        riffdb_storage_api::ChangelogHistoryPointV3,
    ),
    ReplicationFailure,
> {
    let corrupt =
        || ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::CorruptHistory);
    let range_end = primary.tail();
    if range_end.sequence().get() != intent.range_end_sequence
        || crate::replication_role_state::format_hex(&range_end.history_hash())
            != intent.range_end_history_hash
    {
        return Err(corrupt());
    }
    let fork_sequence =
        riffdb_storage_api::ChangelogTransactionSequence::new(intent.fork_point_sequence)
            .ok_or_else(corrupt)?;
    let fork_point = match read_primary_suffix(maintenance_storage, fork_sequence)
        .await?
        .and_then(|suffix| suffix.fork_point)
        .filter(|point| {
            crate::replication_role_state::format_hex(&point.history_hash())
                == intent.fork_point_history_hash
        }) {
        Some(point) => point,
        None => {
            let fork_hash = parse_hex_32(&intent.fork_point_history_hash).ok_or_else(corrupt)?;
            read_proposed_cutover_fork_point(maintenance_storage, fork_sequence, fork_hash)
                .await?
                .ok_or_else(corrupt)?
        }
    };
    Ok((fork_point, range_end))
}

fn parse_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (slot, chunk) in out.iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
        let pair = std::str::from_utf8(chunk).ok()?;
        *slot = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(out)
}

/// Checks whether a deposed primary holds an active `Proposed`/`Activating`
/// proposal sidecar whose cutover `C` equals `(fork_sequence, fork_hash)` and
/// whose frames after `C`'s predecessor `P` are exclusively source-only
/// control frames (`ADR-0380` decision 16).
async fn read_proposed_cutover_fork_point(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    fork_sequence: riffdb_storage_api::ChangelogTransactionSequence,
    fork_hash: [u8; 32],
) -> Result<Option<riffdb_storage_api::ChangelogHistoryPointV3>, ReplicationFailure> {
    let maint = maintenance_storage.clone();
    let proposal = riffdb_commit::seam_ports::spawn_blocking(move || {
        let slot = maint
            .read()
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        let owner = slot.ordinary_ref()?;
        riffdb_storage_redb::RedbOnlineMigrationController::active_proposal_cutover_points(owner)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(storage)?;
    let Some((predecessor, cutover)) = proposal else {
        return Ok(None);
    };
    if cutover.sequence() != fork_sequence || cutover.history_hash() != fork_hash {
        return Ok(None);
    }
    let Some(suffix) = read_primary_suffix(maintenance_storage, predecessor.sequence()).await?
    else {
        return Ok(None);
    };
    if suffix.fork_point == Some(predecessor) {
        Ok(Some(cutover))
    } else {
        Ok(None)
    }
}

/// The in-place path (ADR-0410 Amendment 10 decision 3): opens at T, a point
/// of this store's own history, and is sent the anchor alone; the store's
/// transaction checks the frame at T against the anchor's fact, the tail
/// against the range end and that every frame in the range is source-only,
/// drops the range with the source-only population and lands attached at
/// the anchor under the same instance. The intent is then removed.
async fn discard_in_place(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    path: &std::path::Path,
    source: &FollowerSourceConfig,
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
    fork_point: riffdb_storage_api::ChangelogHistoryPointV3,
    rounds: ProbeRounds,
) -> Result<Option<DeposedStart>, ReplicationFailure> {
    let mut retry = DEPOSED_PROBE_INITIAL;
    // Undecided, the intent stays and the next start resumes from it
    // (Amendment 10 decision 5).
    let anchor = loop {
        match probe_designee(source, (primary.lineage(), fork_point)).await {
            DeposedProbe::Cross(anchor) => break anchor,
            DeposedProbe::Foreign => {
                return Err(ReplicationFailure::Source(
                    riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
                ));
            }
            _ if rounds == ProbeRounds::Once => return Ok(None),
            _ => {
                riffdb_commit::seam_ports::sleep(retry).await;
                retry = retry.saturating_mul(2).min(DEPOSED_PROBE_MAXIMUM);
            }
        }
    };
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe("suffix-anchor");
    suffix_edge("anchor");
    let converted = convert(
        maintenance_storage,
        path,
        &source.database,
        anchor,
        Some(primary.tail()),
    )
    .await?;
    remove_suffix_intent(path, &source.database).await?;
    Ok(Some(converted))
}

/// Removes the suffix intent once the store re-attaches.
pub(super) async fn remove_suffix_intent(
    path: &std::path::Path,
    alias: &DatabaseAlias,
) -> Result<(), ReplicationFailure> {
    let (store, alias) = (path.to_path_buf(), alias.clone());
    riffdb_commit::seam_ports::spawn_blocking(move || {
        crate::replication_role_state::remove_suffix_intent(&store, &alias)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_| ReplicationFailure::Unavailable)?;
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe("suffix-intent-removed");
    suffix_edge("intent-removed");
    Ok(())
}

/// Converts the closed primary store across the anchor (ADR-0410 Amendment 9
/// decision 3), over the source-only range ending at `range_end` when one is
/// named (Amendment 10 decision 3). A refused conversion leaves the primary
/// store unchanged.
async fn convert(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    path: &std::path::Path,
    alias: &riffdb_types::DatabaseAlias,
    anchor: Vec<u8>,
    range_end: Option<riffdb_storage_api::ChangelogHistoryPointV3>,
) -> Result<DeposedStart, ReplicationFailure> {
    // The marker outlives a kill between the conversion's commit and its
    // retirement of the primary's sidecars, so the next start retires them
    // before any follower open (ADR-0410 Amendment 9 decision 3).
    let marked = (path.to_path_buf(), alias.clone());
    riffdb_commit::seam_ports::spawn_blocking(move || {
        crate::replication_role_state::persist_conversion_marker(&marked.0, &marked.1)
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(|_| ReplicationFailure::Unavailable)?;
    // A switchover anchor's predecessor is `S_handoff`, past which the
    // former primary admitted nothing (ADR-0387 Amendment 2 item 1): a store
    // the conversion refuses as corrupt against it holds a write past the
    // hand-off, which fails closed as corrupt history with the store kept.
    let switchover = riffdb_storage_api::AuthoritativeTransactionV3::decode(&anchor)
        .is_ok_and(|receipt| receipt.binding().predecessor.is_some());
    let converted = convert_deposed_primary(maintenance_storage, anchor, range_end).await;
    if switchover && converted == Err(riffdb_storage_api::StorageErrorKind::CorruptData) {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe("deposed-crossing-corrupt");
        return Err(ReplicationFailure::Source(
            riffdb_service::ReplicationStreamErrorV3::CorruptHistory,
        ));
    }
    let converted = converted.ok();
    if converted.is_some() {
        let marked = (path.to_path_buf(), alias.clone());
        riffdb_commit::seam_ports::spawn_blocking(move || {
            crate::replication_role_state::remove_conversion_marker(&marked.0, &marked.1)?;
            crate::replication_role_state::remove_role_state(&marked.0, &marked.1)
        })
        .await
        .map_err(|_| ReplicationFailure::Unavailable)?
        .map_err(|_| ReplicationFailure::Unavailable)?;
    }
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe(if converted.is_some() {
        "deposed-crossed"
    } else {
        "deposed-crossing-refused"
    });
    converted
        .map(DeposedStart::Converted)
        .ok_or(ReplicationFailure::Unavailable)
}

/// The closed primary store's own frames past `fork_sequence`.
async fn read_primary_suffix(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    fork_sequence: riffdb_storage_api::ChangelogTransactionSequence,
) -> Result<Option<riffdb_storage_redb::PrimarySuffixV1>, ReplicationFailure> {
    let maint_read = maintenance_storage.clone();
    riffdb_commit::seam_ports::spawn_blocking(move || {
        let slot = maint_read
            .read()
            .map_err(|_| ReplicationFailure::Unavailable)?;
        let owner = slot
            .ordinary_ref()
            .map_err(|_| ReplicationFailure::Unavailable)?;
        owner.read_primary_suffix(fork_sequence).map_err(|_error| {
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(&format!(
                "primary-suffix-unreadable\t{_error:?}"
            ));
            ReplicationFailure::Unavailable
        })
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
}

/// A deposed primary's designee answer to a follower open of its own
/// lineage and tail (ADR-0410 Amendment 9 decision 2).
pub(super) enum DeposedProbe {
    /// The designee's `Fork` anchor alone, encoded: the store is at its
    /// predecessor tail.
    Cross(Vec<u8>),
    /// `BEHIND_FORK_ANCHOR`: the store is rebuilt.
    Behind,
    /// `TRUNCATE_SUFFIX`: the designee committed the receipt for the range
    /// past its fork point through this store's tail (ADR-0410 Amendment 8
    /// decision 5, Amendment 10 decision 3).
    Truncate,
    /// `HISTORY_DIVERGED`: the store is kept and the probe reopens with
    /// bounded backoff (Amendment 8 decision 5).
    Diverged,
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
    (lineage, point): (
        riffdb_storage_api::ChangelogLineageV3,
        riffdb_storage_api::ChangelogHistoryPointV3,
    ),
) -> DeposedProbe {
    // A test makes the designee's first answers `UNAVAILABLE`
    // (`RIFFDB_DEPOSED_PROBE_UNAVAILABLE` probes); never outside test
    // fixtures.
    #[cfg(feature = "test-fixtures")]
    {
        static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let refusals = std::env::var("RIFFDB_DEPOSED_PROBE_UNAVAILABLE")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        if REFUSED.fetch_add(1, Ordering::SeqCst) < refusals {
            crate::control_plane_host::fixture::observe("deposed-answer\tunavailable");
            return DeposedProbe::Retry;
        }
    }
    let answered = |failure: ReplicationFailure| match failure {
        ReplicationFailure::BehindForkAnchor => DeposedProbe::Behind,
        ReplicationFailure::TruncateSuffix => DeposedProbe::Truncate,
        ReplicationFailure::HistoryDiverged => DeposedProbe::Diverged,
        ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::ForeignLineage) => {
            DeposedProbe::Foreign
        }
        _ => DeposedProbe::Retry,
    };
    let peer = DesigneePeer {
        source: source.clone(),
        endpoint: None,
    };

    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Follower {
            hold_id: *source.hold.as_bytes(),
        },
        after_sequence: point.sequence().get(),
        after_hash: point.history_hash(),
        after_frontier: point.frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
    };
    let mut stream =
        match riffdb_commit::seam_ports::timeout(DEPOSED_PROBE_OPEN, peer.open(request)).await {
            Err(_) => return DeposedProbe::Retry,
            Ok(Err(failure)) => return answered(failure),
            Ok(Ok(stream)) => stream,
        };
    let first =
        match riffdb_commit::seam_ports::timeout(DEPOSED_PROBE_ANSWER, stream.next_item()).await {
            Err(_) => return DeposedProbe::Retry,
            Ok(Err(failure)) => return answered(failure),
            Ok(Ok(first)) => first,
        };
    drop(stream);
    match offered_anchor(first, lineage) {
        AnchorOffer::Anchor(encoded) => DeposedProbe::Cross(encoded),
        AnchorOffer::Refused => DeposedProbe::Foreign,
        AnchorOffer::Undecided => DeposedProbe::Retry,
    }
}

/// What a designee's first item to a tail or follower open on `lineage`
/// offers to cross in place.
pub(super) enum AnchorOffer {
    /// One anchor receipt, encoded, for the store to check again and cross:
    /// a `Fork` anchor of another incarnation (ADR-0410 decision 2), or a
    /// lossless switchover anchor of this incarnation at a higher epoch
    /// directly after the former primary's `S_handoff` (ADR-0387 Amendment 2
    /// item 6).
    Anchor(Vec<u8>),
    /// One receipt that is neither: an anchor this store cannot cross, which
    /// fails closed with the store kept.
    Refused,
    /// Anything else decides nothing.
    Undecided,
}

/// Classifies a designee's first item to a tail or follower open on
/// `lineage` (ADR-0410 decision 2, ADR-0387 Amendment 2 item 6). The store
/// checks the anchor itself again before it crosses.
pub(super) fn offered_anchor(
    first: Option<riffdb_service::ReplicationItem>,
    lineage: riffdb_storage_api::ChangelogLineageV3,
) -> AnchorOffer {
    let Some(riffdb_service::ReplicationItem::Frame(frame_bytes)) = first else {
        return AnchorOffer::Undecided;
    };
    let Ok(frame) = ChangelogFrameV3::decode(&frame_bytes) else {
        return AnchorOffer::Undecided;
    };
    let [anchor] = frame.receipts() else {
        return AnchorOffer::Undecided;
    };
    let promotion = anchor.attribution() == riffdb_storage_api::ChangelogAttributionV3::Promotion;
    let crossable = if anchor.binding().history_incarnation == lineage.history_incarnation() {
        // Of this incarnation, only a switchover anchor sent above this
        // store's epoch is an offer; any other frame is the stream's own.
        if frame.binding().leadership_epoch() <= lineage.leadership_epoch().get() {
            return AnchorOffer::Undecided;
        }
        promotion
            && anchor
                .binding()
                .predecessor
                .and_then(riffdb_storage_api::ChangelogTransactionSequence::checked_next)
                == Some(anchor.binding().sequence)
    } else {
        promotion && anchor.binding().predecessor.is_none()
    };
    if !crossable {
        return AnchorOffer::Refused;
    }
    match anchor.encode() {
        Ok(encoded) => AnchorOffer::Anchor(encoded),
        Err(_) => AnchorOffer::Refused,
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
pub(crate) async fn try_cross_fork_anchor(
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    peer: &dyn ReplicationSourcePort,
    repository: &RedbBootstrapReceiverRepository,
    path: &std::path::Path,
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
    let first =
        match riffdb_commit::seam_ports::timeout(Duration::from_secs(10), stream.next_item()).await
        {
            Err(_) => return CrossingOutcome::Unavailable,
            Ok(Err(failure)) => return answered(failure),
            Ok(Ok(first)) => first,
        };
    drop(stream);
    // An anchor this store cannot cross fails closed, with the store kept;
    // anything but one anchor decides nothing.
    let encoded = match offered_anchor(first, lineage) {
        AnchorOffer::Anchor(encoded) => encoded,
        AnchorOffer::Refused => return CrossingOutcome::Foreign,
        AnchorOffer::Undecided => return CrossingOutcome::Unavailable,
    };
    // A bootstrap attachment still pending names the predecessor lineage,
    // which the crossed store never continues: it is settled here, at the
    // tail the designee answered, so the follower reopens over the crossed
    // store under its registration at the anchor (CPC-011, CPC-012).
    #[cfg(feature = "test-fixtures")]
    let skip_retire = crate::seam_sim_bridge::skip_retire_before_fork_crossing();
    #[cfg(not(feature = "test-fixtures"))]
    let skip_retire = false;
    if !skip_retire {
        let retiring = (repository.clone(), path.to_path_buf());
        let retired = riffdb_commit::seam_ports::spawn_blocking(move || {
            let (repository, path) = retiring;
            match repository.attachment_manifest()? {
                Some(_) => repository.retire_before_fork_crossing(&path, local),
                None => Ok(()),
            }
        })
        .await;
        if !matches!(retired, Ok(Ok(()))) {
            return CrossingOutcome::Unavailable;
        }
    }
    let maint_write = maintenance_storage.clone();
    let crossed = riffdb_commit::seam_ports::spawn_blocking(move || {
        let _custody = maint_write
            .acquire_custody_blocking(riffdb_service::MaintenanceBusyV1::startup_or_recovery());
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
    let local_opt = riffdb_commit::seam_ports::spawn_blocking(move || {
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
    let first_item =
        riffdb_commit::seam_ports::timeout(Duration::from_secs(10), stream.next_item())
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
    let advanced = riffdb_commit::seam_ports::spawn_blocking(move || {
        let _custody = maint_write
            .acquire_custody_blocking(riffdb_service::MaintenanceBusyV1::startup_or_recovery());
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
/// The bounds of one probe: its open, and the designee's first answer. One
/// probe is bounded by their sum, never by a follower start's readiness
/// timeout.
const DEPOSED_PROBE_OPEN: Duration = Duration::from_secs(10);
const DEPOSED_PROBE_ANSWER: Duration = Duration::from_secs(10);

/// Watches the control-plane database for a primary deposed by a `Fork` of
/// another node once it applies that designation (ADR-0410 Amendment 9
/// decision 1). It fences the store at that designation's epoch, so the graph
/// writes no history frame of any kind from then on, and hands the member
/// source to the server loop, which closes the primary graph with no
/// clean-close record and starts the follower runtime; that start probes the
/// designee over the closed store, so every probe names the same tail
/// (Amendment 10 decision 1). Until the graph closes it admits no write,
/// releases nothing and reports its frontier as before.
pub(super) fn spawn_deposed_probe(
    database_index: usize,
    alias: &DatabaseAlias,
    events: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) -> Option<riffdb_commit::seam_ports::SeamJoinHandle<()>> {
    if !crate::control_plane_host::hosted_for(alias) {
        return None;
    }
    let (alias, events) = (alias.clone(), events.clone());
    let scope_alias = alias.clone();
    Some(crate::seam_node_state::spawn_in_database(
        scope_alias,
        async move {
            let mut last_sent_epoch: Option<riffdb_types::LeadershipEpochV1> = None;
            loop {
                riffdb_commit::seam_ports::sleep(DEPOSED_PROBE_INITIAL).await;
                let Some((source, epoch)) = crate::control_plane_host::deposed_source(&alias)
                else {
                    continue;
                };
                if last_sent_epoch == Some(epoch) {
                    continue;
                }
                last_sent_epoch = Some(epoch);
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("deposed-at-runtime");
                if events
                    .send(MultiDatabaseEvent::Deposed(
                        database_index,
                        Box::new(DeposedRestart { source }),
                    ))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        },
    ))
}

/// The member source a deposed primary's follower runtime starts over
/// (ADR-0410 Amendment 9 decision 6).
pub(crate) struct DeposedRestart {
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
/// probes its designee (ADR-0410 Amendment 9 decision 6): its database names
/// the member source, whose hold comes from the control store, never from
/// configuration, and whose lineage the start reads again from the closed
/// store's history roots; the graph's runtime monitor then restarts it as a
/// follower over the store. The store was fenced before, so the close writes
/// no clean-close record (Amendment 10 decision 1). Anything but a serving
/// primary graph is left as it is.
pub(super) fn close_deposed_primary(
    config: &mut ServerConfig,
    graph: Option<&MultiDatabaseGraph>,
    DeposedRestart { source }: DeposedRestart,
) {
    let Some(graph) = graph else {
        return;
    };
    if graph.deprovisioned
        || (graph.graph.is_none() && graph.hibernatable.is_none())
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
    if let Some(hibernatable) = graph.hibernatable.as_ref() {
        hibernatable.stop();
    }
    database.set_follower_override(Some(source));
    crate::control_plane_host::deposed_closed();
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
