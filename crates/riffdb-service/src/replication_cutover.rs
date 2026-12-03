//! API-neutral contract cutover reports and notices on the replication stream
//! (`ADR-0380` decisions 2, 8, 10 and 18). A report is a follower's claim,
//! read by the source only from a registered follower's acknowledged open; it
//! never authorizes anything by itself.

use riffdb_types::ContractMigrationOperationId;
use std::num::NonZeroU64;

/// The replication protocol revision of this release (`ADR-0380` decision
/// 18). A follower sends it on every open and a source on every response.
/// Revision 3 states the sender's lineage on every bootstrap manifest
/// (`ADR-0410` Amendment 6 decision 2); under `REP-010` a peer of any other
/// revision is refused as an unsupported format, in both directions.
pub const REPLICATION_PROTOCOL_REVISION: u32 = 3;

/// One proposal attempt of a contract cutover `C`: its operation, attempt,
/// and `C`'s position and history hash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CutoverAttemptV1 {
    /// The online migration operation the cutover completes.
    pub operation_id: ContractMigrationOperationId,
    /// The proposal attempt.
    pub attempt: NonZeroU64,
    /// `C`'s changelog transaction sequence.
    pub cutover_sequence: NonZeroU64,
    /// `C`'s changelog history hash.
    pub cutover_history_hash: [u8; 32],
}

/// Why a follower refused to prepare an attempt (`ADR-0380` decision 8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutoverPrepareRefusalClassV1 {
    /// The trial application of `C` on the follower's stage failed.
    TrialFailed,
    /// The follower's persisted vote maps above the stream's epoch.
    VoteAboveStreamEpoch,
    /// The follower's store is not at the cutover's predecessor.
    NotAtPredecessor,
}

/// A follower's refusal to prepare an attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CutoverPrepareRefusalV1 {
    /// The online migration operation.
    pub operation_id: ContractMigrationOperationId,
    /// The refused attempt.
    pub attempt: NonZeroU64,
    /// Why it was refused.
    pub class: CutoverPrepareRefusalClassV1,
}

/// The cutover reports one stream open carries. Empty on every open of a
/// peer that predates protocol revision 2.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CutoverStreamReportsV1 {
    /// The follower's stage for this operation is ready (decision 2).
    pub stage_ready: Option<ContractMigrationOperationId>,
    /// The follower is prepared for this attempt (decision 8).
    pub prepared: Option<CutoverAttemptV1>,
    /// The follower refused to prepare this attempt (decision 8).
    pub refused: Option<CutoverPrepareRefusalV1>,
}

impl CutoverStreamReportsV1 {
    /// No report.
    pub const NONE: Self = Self {
        stage_ready: None,
        prepared: None,
        refused: None,
    };

    /// Whether the open carries any report.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.stage_ready.is_none() && self.prepared.is_none() && self.refused.is_none()
    }

    /// Reports ride only on a registered follower's acknowledged open, and a
    /// prepared report and a refusal exclude each other.
    #[must_use]
    pub(crate) const fn admissible_on(&self, follower_open: bool) -> bool {
        (self.is_empty() || follower_open) && !(self.prepared.is_some() && self.refused.is_some())
    }
}
