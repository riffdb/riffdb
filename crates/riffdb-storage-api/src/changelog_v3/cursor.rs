//! Read-only, bounded receipt access from one published durable snapshot.

use super::{AuthoritativeTransactionV3, ChangelogHistoryStateV3};
use crate::StorageError;

/// A value-free refusal of a receipt cursor or its next complete row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangelogCursorErrorV3 {
    /// The requested database or history incarnation differs from the pin.
    ForeignLineage,
    /// The requested leadership epoch differs from the pin.
    StaleEpoch,
    /// The resume position is beyond the pin or substitutes its hash/frontier.
    InvalidPosition,
    /// A bootstrap for an attached registration that has acknowledged a point
    /// past the history's anchor: it is never bootstrapped again (ADR-0410
    /// Amendment 3 decisions 2 and 6).
    BootstrapNotPermitted,
    /// Closed backend refusal; pruned history uses `StorageErrorKind::HistoryPruned`.
    Storage(StorageError),
}

impl From<StorageError> for ChangelogCursorErrorV3 {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl std::fmt::Display for ChangelogCursorErrorV3 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::ForeignLineage => "foreign changelog lineage",
            Self::StaleEpoch => "stale changelog epoch",
            Self::InvalidPosition => "invalid changelog resume position",
            Self::BootstrapNotPermitted => "bootstrap not permitted after acknowledged progress",
            Self::Storage(_) => "changelog storage refusal",
        })
    }
}

impl std::error::Error for ChangelogCursorErrorV3 {}

/// A cursor pinned to one published history, never a live or writer-private view.
/// Each call returns at most one complete frame-bounded receipt; no transaction
/// is split. End is exact at `history().tail()`, including allocator exhaustion.
/// Implementations are fused: after failure they keep refusing, never skip a row.
/// Opening and advancing must not acquire an authoritative mutation lease or
/// change durability. Dropping releases only the immutable read capabilities.
pub trait ChangelogReceiptCursorV3: Send {
    /// The immutable lineage, retained resume floor and covered tail of this pin.
    fn history(&self) -> ChangelogHistoryStateV3;

    /// When opening across a lossless switchover `Promotion` anchor (`anchor > 1`
    /// with `minimum_resume == anchor`), returns the exact predecessor `S_handoff`
    /// point bound by that anchor receipt so `ChangelogFrameCursorV3` frames the
    /// anchor receipt starting at `S_handoff`.
    fn switchover_handoff_point(&self) -> Option<crate::ChangelogHistoryPointV3> {
        None
    }

    /// Returns the exact successor receipt, or exact end. Bytes, keys and hashes
    /// must never appear in diagnostics. Backends validate continuity before return.
    fn next_receipt(
        &mut self,
    ) -> Result<Option<AuthoritativeTransactionV3>, ChangelogCursorErrorV3>;
    /// First-party provider replay admits construction and continuity work before
    /// allocation; the returned immutable receipt retains its final data charge.
    #[doc(hidden)]
    fn next_receipt_admitted_v1(
        &mut self,
        _budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<
        Option<
            riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
                AuthoritativeTransactionV3,
            >,
        >,
        ChangelogCursorErrorV3,
    > {
        Err(StorageError::new(crate::StorageErrorKind::Unavailable, None).into())
    }
}
