//! Write-ahead stream audits while a contract cutover proposal is open
//! (`ADR-0380` decisions 5 and 6, `CQA-006`).
//!
//! A stream open or stream terminal audit is not quorum-held before the
//! stream is served, so the gate does not park it. While a proposal is open
//! it must not reach the coordinator either: it would commit a transaction
//! after `P`, which ends the attempt (decision 1). [`ProposalAuditDiversion`]
//! is the service's [`ProposalAuditPort`]:
//!
//! - Outside a freeze every stream audit goes to the coordinator, counted
//!   in flight until it is answered.
//! - [`ProposalAuditDiversion::freeze`] starts a freeze before `P` is read;
//!   the driver waits for the in-flight audits
//!   ([`ProposalAuditDiversion::drain_in_flight`]) before it reads `P`, so no
//!   audit admitted earlier lands after it.
//! - While frozen, an audit waits until the proposal sidecar is open, then is
//!   appended and synced there before the request is answered. A full log
//!   (4,096 intents or 4 MiB) refuses the request retryably.
//! - Before the intents are committed (after the withdrawal record, or after
//!   `C` on the successor) the driver closes the log, so nothing is appended
//!   after the drain reads it; an audit arriving then waits for the freeze to
//!   end and goes to the coordinator, after the drained intents.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use riffdb_commit::{AdministrationAuditInputView, AdministrationClock};
use riffdb_service::{
    ProposalAuditDiverted, ProposalAuditPort, ProposalAuditRoute, ProposalAuditTicket,
};
use riffdb_storage_api::ProposalAuditIntentV1;
use riffdb_storage_redb::{RedbOnlineMigrationController, RedbProposalAuditLog};
use riffdb_types::ContractMigrationOperationId;

use crate::maintenance_adapter::SharedMaintenanceStorage;

enum AuditLog {
    /// Frozen, and the proposal's sidecar is not open yet.
    Pending,
    /// Intents are appended here.
    Open(Box<RedbProposalAuditLog>),
    /// The intents are being, or have been, committed; nothing is appended.
    Closed,
}

struct DiversionState {
    frozen: bool,
    /// Stream audits routed to the coordinator and not answered yet.
    in_flight: usize,
}

struct Inner {
    clock: Arc<dyn AdministrationClock>,
    state: Mutex<DiversionState>,
    /// Held across an append and its sync, so a close waits for it; never
    /// taken while `state` is held.
    log: Mutex<AuditLog>,
    changed: tokio::sync::watch::Sender<u64>,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, DiversionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_log(&self) -> MutexGuard<'_, AuditLog> {
        self.log.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn frozen(&self) -> bool {
        self.lock().frozen
    }

    fn notify(&self) {
        self.changed.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    /// Appends `intent` once the log is open, or reports that the freeze
    /// ended first.
    async fn write(self: Arc<Self>, intent: ProposalAuditIntentV1) -> ProposalAuditDiverted {
        let mut changed = self.changed.subscribe();
        loop {
            let _ = changed.borrow_and_update();
            if !self.frozen() {
                return ProposalAuditDiverted::Thawed;
            }
            let inner = Arc::clone(&self);
            let pending = intent.clone();
            match tokio::task::spawn_blocking(move || inner.append(pending)).await {
                Ok(Some(outcome)) => return outcome,
                // Not open yet, or closed for the drain: wait for a change.
                Ok(None) => {}
                Err(_) => return ProposalAuditDiverted::Refused,
            }
            if changed.changed().await.is_err() {
                return ProposalAuditDiverted::Refused;
            }
        }
    }

    /// Appends and syncs `intent` under the log lock, so a close waits for
    /// it. `None` when the log is not open.
    fn append(&self, intent: ProposalAuditIntentV1) -> Option<ProposalAuditDiverted> {
        let mut log = self.lock_log();
        let AuditLog::Open(open) = &mut *log else {
            return None;
        };
        Some(match open.append(intent) {
            Ok(_) => ProposalAuditDiverted::Synced,
            Err(_) => ProposalAuditDiverted::Refused,
        })
    }
}

/// The routing of stream audits around an open proposal, one per database
/// generation.
#[derive(Clone)]
pub(crate) struct ProposalAuditDiversion(Arc<Inner>);

impl std::fmt::Debug for ProposalAuditDiversion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProposalAuditDiversion")
    }
}

/// Counts one coordinator-bound stream audit until it is answered.
struct InFlight(Arc<Inner>);

impl Drop for InFlight {
    fn drop(&mut self) {
        {
            let mut state = self.0.lock();
            state.in_flight = state.in_flight.saturating_sub(1);
        }
        self.0.notify();
    }
}

impl ProposalAuditDiversion {
    /// Stamps write-ahead intents with `clock`, the coordinator's
    /// administration clock.
    pub(crate) fn new(clock: Arc<dyn AdministrationClock>) -> Self {
        Self(Arc::new(Inner {
            clock,
            state: Mutex::new(DiversionState {
                frozen: false,
                in_flight: 0,
            }),
            log: Mutex::new(AuditLog::Closed),
            changed: tokio::sync::watch::channel(0).0,
        }))
    }

    /// Starts a freeze: from now on stream audits wait for the proposal's
    /// sidecar instead of reaching the coordinator. Dropping the guard ends
    /// it.
    pub(crate) fn freeze(&self) -> ProposalAuditFreeze {
        *self.0.lock_log() = AuditLog::Pending;
        self.0.lock().frozen = true;
        self.0.notify();
        ProposalAuditFreeze(Arc::clone(&self.0))
    }

    /// Waits until every stream audit routed to the coordinator before the
    /// freeze has been answered, so none of them commits after `P`.
    pub(crate) async fn drain_in_flight(&self) {
        let mut changed = self.0.changed.subscribe();
        loop {
            let _ = changed.borrow_and_update();
            if self.0.lock().in_flight == 0 {
                return;
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    /// Opens the `Proposed` operation's sidecar for the waiting intents. A
    /// sidecar that cannot be opened leaves the log closed, so the audits wait
    /// for the freeze to end, bounded by their own deadlines.
    pub(crate) fn open_log(
        &self,
        storage: &SharedMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) {
        let log = storage.read().ok().and_then(|slot| {
            let maintenance = slot.ordinary_ref().ok()?;
            RedbOnlineMigrationController::open_proposal_audit_log(maintenance, operation_id).ok()
        });
        {
            let mut current = self.0.lock_log();
            if !matches!(*current, AuditLog::Pending) || !self.0.frozen() {
                return;
            }
            *current = log.map_or(AuditLog::Closed, |log| AuditLog::Open(Box::new(log)));
        }
        self.0.notify();
    }

    /// Closes the log before its intents are committed: an append in progress
    /// finishes first, and nothing is appended afterwards.
    pub(crate) fn close_log(&self) {
        *self.0.lock_log() = AuditLog::Closed;
        self.0.notify();
    }
}

impl ProposalAuditPort for ProposalAuditDiversion {
    fn route(&self, input: &dyn AdministrationAuditInputView) -> ProposalAuditRoute {
        {
            let mut state = self.0.lock();
            if !state.frozen {
                state.in_flight = state.in_flight.saturating_add(1);
                drop(state);
                return ProposalAuditRoute::Coordinator(ProposalAuditTicket::new(InFlight(
                    Arc::clone(&self.0),
                )));
            }
        }
        let intent =
            match riffdb_commit::prepare_write_ahead_audit_intent(self.0.clock.as_ref(), input) {
                Ok(intent) => ProposalAuditIntentV1::new(intent),
                Err(_) => {
                    return ProposalAuditRoute::Divert(Box::pin(std::future::ready(
                        ProposalAuditDiverted::Refused,
                    )));
                }
            };
        ProposalAuditRoute::Divert(Box::pin(Arc::clone(&self.0).write(intent)))
    }
}

/// An open audit freeze; dropping it ends the freeze and closes the log.
#[must_use = "the audit freeze ends when the guard drops"]
pub(crate) struct ProposalAuditFreeze(Arc<Inner>);

impl Drop for ProposalAuditFreeze {
    fn drop(&mut self) {
        *self.0.lock_log() = AuditLog::Closed;
        self.0.lock().frozen = false;
        self.0.notify();
    }
}

#[cfg(test)]
#[path = "proposal_audit_tests.rs"]
mod tests;
