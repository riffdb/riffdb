//! Supervised continuous tail: one receiver, bounded retry, actual custody drain.
use super::*;
use riffdb_commit::seam_ports::{self, SeamJoinHandle};
use tokio::sync::oneshot;

const INITIAL_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);
/// Consecutive behind-a-step refusals after which a control-plane follower
/// reports its source stalled. With the doubling backoff this is about one
/// minute of refusals; the follower keeps retrying at the bounded backoff.
pub(crate) const STALL_REPORT_ATTEMPTS: u32 = 8;

/// Owns a validated continuous receiver until its actual storage work ends.
/// This task is not application readiness and never constructs a primary writer.
/// Dropping the handle requests shutdown; the task retains all custody needed
/// to drain a cancelled blocking operation even when its caller disappears.
pub struct RunningFollowerReceiver {
    stop: Option<oneshot::Sender<()>>,
    task: Option<SeamJoinHandle<Result<(), Failure>>>,
    result: Option<Result<(), Failure>>,
}
impl RunningFollowerReceiver {
    /// Starts on the current Tokio runtime after bootstrap publication or fully
    /// validated reopen. The peer must own verified transport and credentials.
    pub fn start(
        receiver: FollowerReceiver,
        peer: Arc<dyn ReplicationSourcePort>,
    ) -> Result<Self, Failure> {
        Self::start_inner(receiver, peer, None)
    }

    /// Joins receiver completion to the daemon's existing per-generation fence.
    pub(crate) fn start_with_routing(
        receiver: FollowerReceiver,
        peer: Arc<dyn ReplicationSourcePort>,
        routing: crate::runtime_support::RuntimeRoutingState,
    ) -> Result<Self, Failure> {
        Self::start_inner(receiver, peer, Some(routing))
    }

    fn start_inner(
        receiver: FollowerReceiver,
        peer: Arc<dyn ReplicationSourcePort>,
        routing: Option<crate::runtime_support::RuntimeRoutingState>,
    ) -> Result<Self, Failure> {
        let capacity = Arc::clone(receiver.owner.as_ref().ok_or_else(busy)?.permit.semaphore());
        let (stop, stopped) = oneshot::channel();
        let guard = ReceiverRoutingGuard(routing);
        let task = crate::seam_node_state::spawn_inheriting_database(async move {
            let _guard = guard;
            run(receiver, peer, stopped, capacity).await
        });
        Ok(Self {
            stop: Some(stop),
            task: Some(task),
            result: None,
        })
    }

    /// Observes a terminal refusal or completed shutdown, including storage drain.
    /// Cancellation of this wait retains the task and may be retried.
    pub async fn finished(&mut self) -> Result<(), Failure> {
        if let Some(result) = self.result {
            return result;
        }
        let result = match self.task.as_mut().ok_or_else(busy)?.await {
            Ok(result) => result,
            Err(_) => Err(busy()),
        };
        self.task = None;
        self.result = Some(result);
        result
    }

    /// Interrupts network receive/backoff, drains any complete received frame,
    /// then waits for actual engine release.
    /// The normal follower close never writes a source CLEAN lifecycle record.
    pub async fn shutdown(mut self) -> Result<(), Failure> {
        self.request_stop();
        self.finished().await
    }

    fn request_stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// Captured before spawning so even an unpolled or panicked task fences routing.
struct ReceiverRoutingGuard(Option<crate::runtime_support::RuntimeRoutingState>);
impl Drop for ReceiverRoutingGuard {
    fn drop(&mut self) {
        use riffdb_service::{AuthoritativeReadinessFailure, ServiceHealthHooks};
        if let Some(routing) = &self.0 {
            routing.fail_authoritative_readiness(AuthoritativeReadinessFailure::CoordinatorFenced);
        }
    }
}
impl Drop for RunningFollowerReceiver {
    fn drop(&mut self) {
        self.request_stop();
    }
}
impl std::fmt::Debug for RunningFollowerReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RunningFollowerReceiver([redacted])")
    }
}

async fn run(
    mut receiver: FollowerReceiver,
    peer: Arc<dyn ReplicationSourcePort>,
    stopped: oneshot::Receiver<()>,
    capacity: Arc<Semaphore>,
) -> Result<(), Failure> {
    let mut stopped = StopSignal::observed(stopped);
    let initial_retry = INITIAL_RETRY;
    let mut retry = initial_retry;
    let mut refused_behind_a_step = 0_u32;
    let mut refusals = crate::replication_follower_refusal::SourceRefusalMonitor::new();
    let outcome = loop {
        if stopped.requested() {
            break Ok(());
        }
        // A test's restart of this generation over the same store.
        #[cfg(feature = "test-fixtures")]
        if crate::control_plane_host::fixture::generation_restart_due() {
            break Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
            ));
        }
        // Stop is observed only at network waits. Once receive returns a complete
        // frame, keep the same owner through apply and local acknowledgement.
        let result = receiver
            .advance_until_stopped(peer.as_ref(), &mut stopped)
            .await;
        match result {
            Ok(Some(_point)) => {
                // A test's view of this member's durable applied application
                // commit head.
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe_applied(
                    _point.frontier().application().map_or(0, |head| head.get()),
                );
                retry = initial_retry;
                refused_behind_a_step = 0;
                receiver.clear_suffix_probe();
                receiver.report_source_stall(false);
                refusals.accepted();
                crate::replication_follower_refusal::SourceRefusalMonitor::reattached();
                continue;
            }
            Ok(None) => {
                // A healthy source can close at its idle/lifetime limit. Reset
                // failure backoff so prior silence does not delay new commits.
                retry = initial_retry;
                refused_behind_a_step = 0;
                receiver.clear_suffix_probe();
                receiver.report_source_stall(false);
                refusals.accepted();
                // An end that owes an acknowledging reopen or a cutover report
                // update reopens now without retry pacing (`ADR-0380`
                // decisions 2, 8 and 10; `ADR-0413` decision 3).
                if receiver.has_pending_cutover()
                    || receiver.take_prompt_reopen()
                    || receiver.take_cutover_report_reopen()
                {
                    continue;
                }
            }
            // A refusal that lasts the stall period is reported (RDB-LOG-0309)
            // and degrades replication health until the source accepts again.
            Err(error) if transient(error) && receiver.owner.is_some() => {
                if refusals.refused(error) {
                    receiver.report_source_refusal();
                }
                // ADR-0380 decision 10: a prepared follower awaiting
                // `cutover_held` or the swapped successor retries without
                // exponential backoff.
                if receiver.is_prepared_awaiting_held() {
                    retry = Duration::from_millis(25);
                }
            }
            // A ready designee in another incarnation sent its `Fork` anchor
            // alone at this store's tail: that frame alone starts a crossing.
            // The receiver ends so its generation restarts and crosses the
            // anchor in place before it reopens (ADR-0410 decision 2,
            // Amendment 5 decision 3).
            Err(error) if receiver.under_control_plane() && receiver.take_fork_anchor_offered() => {
                // A test's hold before the generation ends to cross: the
                // follower keeps serving reads and acknowledges nothing.
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::hold_fork_crossing().await;
                let _ = crate::control_plane_host::request_fork_crossing();
                break Err(error);
            }
            // Behind the designee's `Fork` anchor: the open is not retried.
            // The refusal is reported once (`RDB-LOG-0309`, `retry=false`),
            // and the generation restarts to rebuild this store from the
            // designee under its anchor registration, with no operator step
            // (Amendment 5 decision 3).
            Err(error @ Failure::BehindForkAnchor) if receiver.under_control_plane() => {
                if let Some(marker) = receiver.silent_unheld_cutover() {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::FollowerUnheldCutoverAbandoned {
                            operation_id: marker.operation_id(),
                            attempt: marker.attempt().get(),
                        },
                    );
                }
                if refusals.refused_terminally(error) {
                    receiver.report_source_refusal();
                }
                // A test's hold before the generation ends to rebuild.
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::hold_fork_crossing().await;
                crate::control_plane_host::request_rebuild();
                break Err(error);
            }
            // Past the designee's `Fork` anchor under a committed
            // `DiscardSuffix` receipt (ADR-0410 Amendment 8 decision 5): the
            // open is not retried, the refusal is reported once, and the
            // generation restarts to persist its sibling suffix intent and
            // rebuild under the receipt with no operator step.
            Err(error @ Failure::TruncateSuffix) if receiver.under_control_plane() => {
                if let Some(marker) = receiver.silent_unheld_cutover() {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::FollowerUnheldCutoverAbandoned {
                            operation_id: marker.operation_id(),
                            attempt: marker.attempt().get(),
                        },
                    );
                }
                if refusals.refused_terminally(error) {
                    receiver.report_source_refusal();
                }
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::hold_fork_crossing().await;
                crate::control_plane_host::request_suffix_truncation();
                break Err(error);
            }
            // Past the designee's `Fork` anchor without a suffix receipt
            // (ADR-0410 Amendment 8 decisions 2 & 5): if our previous open was
            // a vote-fenced `Tail` open and our applied `Fork` anchor matches
            // this store's incarnation, probe once with `Follower { hold_id }`
            // so a quorum or rebootstrap-permitted designee can commit its
            // receipt and answer `TruncateSuffix`. Otherwise (genuine
            // divergence under local-ack mode), keep the store intact, report
            // `history_diverged`, and retry at bounded backoff so a later
            // `riffdb follower rebootstrap` reaches it.
            Err(error @ Failure::HistoryDiverged)
                if receiver.under_control_plane() && receiver.owner.is_some() =>
            {
                if receiver.advance_suffix_probe_on_diverged() {
                    retry = Duration::from_millis(25);
                } else if let Some(marker) = receiver.silent_unheld_cutover() {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::FollowerUnheldCutoverAbandoned {
                            operation_id: marker.operation_id(),
                            attempt: marker.attempt().get(),
                        },
                    );
                    if refusals.refused_terminally(error) {
                        receiver.report_source_refusal();
                    }
                    break Err(error);
                } else if refusals.refused(error) {
                    receiver.report_source_refusal();
                }
            }
            // Fenced by the control plane's vote: paused, not failed. The
            // store and its reads stay, so the member still reports its
            // durable frontier; it retries at the bounded backoff.
            Err(_) if receiver.fenced_by_vote() && receiver.owner.is_some() => {}
            // Under a control plane a source's stale-epoch refusal means this
            // follower is behind the source's epoch step (or the source is
            // behind a designation): it reconnects at the bounded backoff and
            // resumes, as a Raft follower behind a term does. Only a foreign
            // lineage is terminal.
            // After a bounded number of refusals it reports the stall once
            // (degraded replication health and one operational event) and
            // keeps retrying.
            Err(error) if receiver.behind_a_step(error) && receiver.owner.is_some() => {
                refused_behind_a_step = refused_behind_a_step.saturating_add(1);
                if refused_behind_a_step >= STALL_REPORT_ATTEMPTS {
                    receiver.report_source_stall(true);
                }
            }
            // ADR-0380 decision 14: a silent-at-`C` follower whose primary
            // diverged from `C` (`TruncateSuffix`, `HistoryDiverged`, or
            // `InvalidPosition`) reports `unheld_cutover_abandoned`. Under a
            // control plane, `TruncateSuffix` triggers sibling-store truncation
            // through the daemon; without a control plane, the follower stops
            // closed awaiting re-bootstrap.
            Err(
                error @ (Failure::TruncateSuffix
                | Failure::BehindForkAnchor
                | Failure::HistoryDiverged
                | Failure::Source(riffdb_service::ReplicationStreamErrorV3::InvalidPosition)),
            ) if receiver.silent_unheld_cutover().is_some() => {
                if let Some(marker) = receiver.silent_unheld_cutover() {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::FollowerUnheldCutoverAbandoned {
                            operation_id: marker.operation_id(),
                            attempt: marker.attempt().get(),
                        },
                    );
                }
                if refusals.refused_terminally(error) {
                    receiver.report_source_refusal();
                }
                if receiver.under_control_plane()
                    && matches!(error, Failure::TruncateSuffix | Failure::BehindForkAnchor)
                {
                    crate::control_plane_host::request_rebuild();
                }
                break Err(error);
            }
            // An authorization refusal stays terminal; it is reported once
            // (RDB-LOG-0309, retry=false) and degrades replication health.
            // Under a control plane a foreign lineage is terminal too: the
            // member keeps its store, neither crosses nor rebuilds, and
            // reports it at once (ADR-0410 Amendment 5 decision 3).
            Err(error) => {
                let reported = if receiver.under_control_plane()
                    && error
                        == Failure::Source(riffdb_service::ReplicationStreamErrorV3::ForeignLineage)
                {
                    refusals.refused_as_foreign()
                } else {
                    refusals.refused_terminally(error)
                };
                if reported {
                    receiver.report_source_refusal();
                }
                break Err(error);
            }
        }
        // EOF is also paced: an idle or repeatedly closing source cannot cause
        // a reconnect spin or unbounded acknowledgement/attachment churn.
        tokio::select! {
            biased;
            _ = stopped.wait() => break Ok(()),
            () = seam_ports::sleep(retry) => {},
        }
        if result.is_err() {
            retry = retry.saturating_mul(2).min(MAX_RETRY);
        }
    };
    #[cfg(feature = "test-fixtures")]
    if let Err(error) = outcome {
        crate::control_plane_host::fixture::observe(&format!("follower-ended\t{error:?}"));
    }
    let close = if receiver.owner.is_some() {
        receiver.close().await.map_err(storage)
    } else {
        // A cancelled advance has moved custody into its blocking operation.
        // Dropping this shell cannot release that operation's capacity early.
        drop(receiver);
        Ok(())
    };
    // Custody drops storage before its permit. This acquisition proves that a
    // detached blocking apply/close has ended, rather than guessing from a timer.
    let drained = capacity.acquire_owned().await.map_err(|_| busy())?;
    drop(drained);
    outcome.and(close)
}

/// A sticky supervisor stop. An unobserved signal preserves direct callers'
/// existing cancellation behavior; only the owning worker drives graceful drain.
pub(super) struct StopSignal {
    receiver: Option<oneshot::Receiver<()>>,
    requested: bool,
}
impl StopSignal {
    pub(super) fn unobserved() -> Self {
        Self {
            receiver: None,
            requested: false,
        }
    }
    fn observed(receiver: oneshot::Receiver<()>) -> Self {
        Self {
            receiver: Some(receiver),
            requested: false,
        }
    }
    fn requested(&mut self) -> bool {
        if self.requested {
            return true;
        }
        self.requested = self.receiver.as_mut().is_some_and(|receiver| {
            !matches!(
                receiver.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            )
        });
        self.requested
    }
    async fn wait(&mut self) {
        if self.requested() {
            return;
        }
        match self.receiver.as_mut() {
            Some(receiver) => {
                let _ = receiver.await;
            }
            None => std::future::pending().await,
        }
        self.requested = true;
    }
    pub(super) async fn network<T>(
        &mut self,
        operation: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        tokio::select! {
            biased;
            () = self.wait() => None,
            result = operation => Some(result),
        }
    }
}
