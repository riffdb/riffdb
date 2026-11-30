//! Write-ahead stream audits while a contract cutover proposal is open
//! (`ADR-0380` decision 6, `CQA-006`).
//!
//! A stream open or stream terminal audit is committed locally today and is
//! not quorum-held before the stream is served. While a proposal is open no
//! audit may reach the coordinator: it would commit a transaction after `P`
//! and end the attempt. The host's [`ProposalAuditPort`] routes such an audit
//! either to the coordinator, as usual, or into the proposal sidecar, synced
//! before the stream is answered, from which it commits after the withdrawal
//! record or after `C`.

use std::future::Future;
use std::pin::Pin;

use riffdb_commit::AdministrationAuditInputView;
use riffdb_types::ServiceOperationV1;

/// Keeps a coordinator-bound stream audit counted until it is answered, so
/// a proposal that starts meanwhile waits for it before it reads `P`.
pub struct ProposalAuditTicket(
    #[expect(
        dead_code,
        reason = "RAII guard: dropping it ends the audit's in-flight count"
    )]
    Option<Box<dyn Send + Sync>>,
);

impl ProposalAuditTicket {
    /// A ticket that holds `guard` until the audit is answered.
    #[must_use]
    pub fn new(guard: impl Send + Sync + 'static) -> Self {
        Self(Some(Box::new(guard)))
    }

    /// A ticket that counts nothing.
    #[must_use]
    pub const fn none() -> Self {
        Self(None)
    }
}

impl std::fmt::Debug for ProposalAuditTicket {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProposalAuditTicket")
    }
}

/// How a diverted audit ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProposalAuditDiverted {
    /// The intent is synced in the proposal sidecar; the request may be
    /// answered.
    Synced,
    /// The proposal ended before the intent was written: route it again.
    Thawed,
    /// The sidecar refused the intent (a full log, or one that cannot be
    /// written): the request is refused retryably.
    Refused,
}

/// The write of one diverted audit into the proposal sidecar.
pub type ProposalAuditDiversion = Pin<Box<dyn Future<Output = ProposalAuditDiverted> + Send>>;

/// Where a stream audit goes.
pub enum ProposalAuditRoute {
    /// No proposal is open: the coordinator commits it while the ticket is
    /// held.
    Coordinator(ProposalAuditTicket),
    /// A proposal is open: the audit is written ahead into its sidecar.
    Divert(ProposalAuditDiversion),
}

impl std::fmt::Debug for ProposalAuditRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Coordinator(_) => formatter.write_str("ProposalAuditRoute::Coordinator"),
            Self::Divert(_) => formatter.write_str("ProposalAuditRoute::Divert"),
        }
    }
}

/// The host's routing of stream audits around an open cutover proposal.
pub trait ProposalAuditPort: Send + Sync {
    /// Routes one stream audit. A diversion stamps the intent with the
    /// coordinator's administration clock when it is routed.
    fn route(&self, input: &dyn AdministrationAuditInputView) -> ProposalAuditRoute;
}

/// The operations whose open and terminal audits are written ahead while a
/// proposal is open: the audited streams.
#[must_use]
pub(crate) const fn is_stream_audit(operation: ServiceOperationV1) -> bool {
    matches!(
        operation,
        ServiceOperationV1::StreamChangelog
            | ServiceOperationV1::SubscribeToCommits
            | ServiceOperationV1::TailEvents
            | ServiceOperationV1::ConsumeEventStream
            | ServiceOperationV1::ConsumeContextualSubscription
    )
}

/// The operations whose standalone refusal (a `Denied`, `Failed` or
/// `Cancelled` row written before any `Started` row) is written ahead while a
/// proposal is open. A primary fence is admitted past the proposal's
/// backstops only when it is performed (`ADR-0380` Amendment 1): its request
/// refused before its `Started` row performs no fence, so its row must not
/// end the attempt either.
#[must_use]
pub(crate) const fn is_standalone_written_ahead_operation(operation: ServiceOperationV1) -> bool {
    matches!(operation, ServiceOperationV1::FenceReplicationPrimary)
}

/// How often one audit is routed again after the proposal it waited for
/// ended, before it is refused retryably.
pub(crate) const MAX_PROPOSAL_AUDIT_ROUTES: usize = 8;
