//! Control-plane RPC refusal telemetry (ADR-0393 Amendment 1, WP-984).
//!
//! A control RPC between members is authorised by the member leaf and the
//! membership alone, so its only refusals at authentication and member
//! binding are `UNAUTHENTICATED` and `NOT_MEMBER`. Each is counted per
//! closed refusal and closed method, with no identity, token, certificate or
//! name. The control endpoint is held by the process, not by a data
//! generation, so the counters are process-held too: they survive every
//! generation restart and are read by whichever generation exports metrics.

use std::sync::atomic::{AtomicU64, Ordering};

/// A control RPC's refusal at authentication or member binding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRpcRefusalKind {
    /// No verified leaf, or a leaf outside its validity period.
    Unauthenticated,
    /// The leaf is not bound to the member the request names.
    NotMember,
}

impl ControlRpcRefusalKind {
    /// Every refusal, in exposition order.
    pub const ALL: [Self; CONTROL_RPC_REFUSAL_KINDS] = [Self::Unauthenticated, Self::NotMember];

    /// The bounded `refusal` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::NotMember => "not_member",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Unauthenticated => 0,
            Self::NotMember => 1,
        }
    }
}

/// The control RPC method a refusal answered, a closed set.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRpcMethodLabel {
    /// Log replication and heartbeat.
    Append,
    /// A vote request.
    Vote,
    /// A pre-vote request.
    PreVote,
    /// A snapshot installation.
    InstallSnapshot,
    /// A leadership transfer.
    TransferLeader,
    /// A frontier report.
    FrontierReport,
    /// A pre-participation rollback check (ADR-0387 Amendment 10).
    RollbackCheck,
    /// Multi-database transport-level `Append` heartbeat batch (`ADR-0444`).
    AppendBatch,
}

impl ControlRpcMethodLabel {
    /// Every method, in exposition order.
    pub const ALL: [Self; CONTROL_RPC_METHODS] = [
        Self::Append,
        Self::Vote,
        Self::PreVote,
        Self::InstallSnapshot,
        Self::TransferLeader,
        Self::FrontierReport,
        Self::RollbackCheck,
        Self::AppendBatch,
    ];

    /// The bounded `method` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Vote => "vote",
            Self::PreVote => "pre_vote",
            Self::InstallSnapshot => "install_snapshot",
            Self::TransferLeader => "transfer_leader",
            Self::FrontierReport => "frontier_report",
            Self::RollbackCheck => "rollback_check",
            Self::AppendBatch => "append_batch",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Append => 0,
            Self::Vote => 1,
            Self::PreVote => 2,
            Self::InstallSnapshot => 3,
            Self::TransferLeader => 4,
            Self::FrontierReport => 5,
            Self::RollbackCheck => 6,
            Self::AppendBatch => 7,
        }
    }
}

/// Closed refusal count.
pub const CONTROL_RPC_REFUSAL_KINDS: usize = 2;
/// Closed method count.
pub const CONTROL_RPC_METHODS: usize = 8;

static REFUSALS: [[AtomicU64; CONTROL_RPC_METHODS]; CONTROL_RPC_REFUSAL_KINDS] =
    [const { [const { AtomicU64::new(0) }; CONTROL_RPC_METHODS] }; CONTROL_RPC_REFUSAL_KINDS];

/// Counts one control RPC refusal. Saturates; never blocks or allocates.
pub fn record_control_rpc_refusal(refusal: ControlRpcRefusalKind, method: ControlRpcMethodLabel) {
    let counter = &REFUSALS[refusal.index()][method.index()];
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

/// The process's control RPC refusal counts, by refusal then method, in the
/// `ALL` orders.
#[must_use]
pub fn control_rpc_refusals() -> [[u64; CONTROL_RPC_METHODS]; CONTROL_RPC_REFUSAL_KINDS] {
    std::array::from_fn(|refusal| {
        std::array::from_fn(|method| REFUSALS[refusal][method].load(Ordering::Relaxed))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_counts_once_under_its_own_refusal_and_method() {
        let before = control_rpc_refusals();
        record_control_rpc_refusal(
            ControlRpcRefusalKind::NotMember,
            ControlRpcMethodLabel::Vote,
        );
        let after = control_rpc_refusals();
        for refusal in ControlRpcRefusalKind::ALL {
            for method in ControlRpcMethodLabel::ALL {
                let grew = after[refusal.index()][method.index()]
                    - before[refusal.index()][method.index()];
                let expected = u64::from(
                    refusal == ControlRpcRefusalKind::NotMember
                        && method == ControlRpcMethodLabel::Vote,
                );
                // Other tests in this process may count concurrently only
                // through the exposition test, which records nothing.
                assert_eq!(grew, expected, "{refusal:?} {method:?}");
            }
        }
    }
}
