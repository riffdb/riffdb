//! Bounded V3 retained-root values. Structural consistency does not certify
//! startup validation, ancestry, durable publication, or permission to prune.

use riffdb_types::{DatabaseId, DualFrontier, StoreInstanceId};

use super::{
    AuthoritativeTransactionV3, ChangelogTransactionAllocator, ChangelogTransactionSequence,
    ChangelogV3Error, LeadershipEpochV1,
};

/// Exact lineage fence and checked catalog binding; neither grants source authority.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ChangelogLineageV3 {
    database_id: DatabaseId,
    history_incarnation: u64,
    leadership_epoch: LeadershipEpochV1,
    catalog_digest: [u8; 32],
}

impl ChangelogLineageV3 {
    /// Reconstructs the nonzero fences under the reserved catalog V1, the
    /// identity the frozen vectors were built with (VER-007). Only tests use
    /// it, and only for those vectors: production and any current-store test
    /// name catalog V3 through [`Self::new_with_catalog`].
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn new_frozen_catalog_v1(
        database_id: DatabaseId,
        history_incarnation: u64,
        leadership_epoch: LeadershipEpochV1,
    ) -> Result<Self, ChangelogV3Error> {
        Self::new_with_catalog(
            database_id,
            history_incarnation,
            leadership_epoch,
            crate::AuthoritativeStateCatalogV1.digest(),
        )
    }
    /// Reconstructs one explicitly selected, supported catalog. Callers must
    /// obtain this identity from validated durable or authenticated peer evidence.
    /// Only catalog V3 is supported; the reserved catalog V1 and V2 identities
    /// are refused (ADR-0399) except where tests decode their frozen vectors.
    pub fn new_with_catalog(
        database_id: DatabaseId,
        history_incarnation: u64,
        leadership_epoch: LeadershipEpochV1,
        catalog_digest: [u8; 32],
    ) -> Result<Self, ChangelogV3Error> {
        if history_incarnation == 0 || !super::supported_catalog(catalog_digest) {
            return Err(ChangelogV3Error::InvalidEncoding);
        }
        Ok(Self {
            database_id,
            history_incarnation,
            leadership_epoch,
            catalog_digest,
        })
    }
    /// Permanent database identity.
    #[must_use]
    pub const fn database_id(self) -> DatabaseId {
        self.database_id
    }
    /// Destructive-restore and promotion fence.
    #[must_use]
    pub const fn history_incarnation(self) -> u64 {
        self.history_incarnation
    }
    /// Nonzero leadership fence.
    #[must_use]
    pub const fn leadership_epoch(self) -> LeadershipEpochV1 {
        self.leadership_epoch
    }
    /// Exact validated catalog identity; never silently replaced by the current one.
    #[must_use]
    pub const fn catalog_digest(self) -> [u8; 32] {
        self.catalog_digest
    }

    /// Whether `later` is this lineage or this lineage after epoch steps
    /// (`ADR-0403` decision 1): the same database, incarnation and catalog,
    /// at an epoch not below this one. Within one incarnation only an epoch
    /// step or a switchover promotion moves the epoch, and a switchover
    /// re-anchors history and removes every source hold, so a hold or
    /// registration of the current anchor's chain continues into the current
    /// lineage exactly when this holds. This proves no step was retained.
    #[must_use]
    pub fn continues_into(self, later: Self) -> bool {
        self.database_id == later.database_id
            && self.history_incarnation == later.history_incarnation
            && self.catalog_digest == later.catalog_digest
            && self.leadership_epoch <= later.leadership_epoch
    }
}

/// A receipt position with its exact checksum and dual frontier, not a bare counter.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ChangelogHistoryPointV3 {
    sequence: ChangelogTransactionSequence,
    history_hash: [u8; 32],
    frontier: DualFrontier,
}

impl ChangelogHistoryPointV3 {
    /// Reconstructs a point; its storage owner must validate the retained receipt.
    #[must_use]
    pub const fn new(
        sequence: ChangelogTransactionSequence,
        history_hash: [u8; 32],
        frontier: DualFrontier,
    ) -> Self {
        Self {
            sequence,
            history_hash,
            frontier,
        }
    }
    /// Derives the exact point from complete canonical receipt bytes.
    pub fn from_receipt(receipt: &AuthoritativeTransactionV3) -> Result<Self, ChangelogV3Error> {
        Ok(Self::new(
            receipt.binding().sequence,
            receipt.history_hash()?,
            receipt.binding().covered_frontier,
        ))
    }
    /// Physical receipt position.
    #[must_use]
    pub const fn sequence(self) -> ChangelogTransactionSequence {
        self.sequence
    }
    /// Exact history checksum; never diagnostic data.
    #[must_use]
    pub const fn history_hash(self) -> [u8; 32] {
        self.history_hash
    }
    /// Application and administration frontiers covered at this position.
    #[must_use]
    pub const fn frontier(self) -> DualFrontier {
        self.frontier
    }

    /// Checks monotone sequence/frontier shape and exact identity at equality.
    /// This value comparison does not prove receipt ancestry or durability.
    #[must_use]
    pub fn precedes_or_equals(self, other: Self) -> bool {
        if self.sequence == other.sequence {
            return self == other;
        }
        self.sequence < other.sequence
            && (self.frontier == other.frontier || other.frontier.advances_from(self.frontier))
    }
}

/// Lineage-shared materialized history roots at one engine checkpoint.
/// `minimum_resume` is the earliest resumable fence, not proof that its receipt
/// or any successor can be deleted. Storage additionally verifies ancestry and
/// a later known-durable checkpoint plus all registered retention fences.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ChangelogHistoryStateV3 {
    lineage: ChangelogLineageV3,
    anchor: ChangelogHistoryPointV3,
    tail: ChangelogHistoryPointV3,
    minimum_resume: ChangelogHistoryPointV3,
    minimum_resume_epoch: LeadershipEpochV1,
}

impl ChangelogHistoryStateV3 {
    /// Checks bounded root consistency. No read, write or reclamation permit is minted.
    /// `minimum_resume_epoch` is the boundary epoch in force at
    /// `minimum_resume` (ADR-0403 decision 9); it is never above the lineage's.
    pub fn new(
        lineage: ChangelogLineageV3,
        anchor: ChangelogHistoryPointV3,
        tail: ChangelogHistoryPointV3,
        minimum_resume: ChangelogHistoryPointV3,
        minimum_resume_epoch: LeadershipEpochV1,
    ) -> Result<Self, ChangelogV3Error> {
        if !anchor.precedes_or_equals(minimum_resume)
            || !minimum_resume.precedes_or_equals(tail)
            || minimum_resume_epoch > lineage.leadership_epoch
        {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(Self {
            lineage,
            anchor,
            tail,
            minimum_resume,
            minimum_resume_epoch,
        })
    }

    /// [`Self::new`] for a history with no epoch step retained after
    /// `minimum_resume`: the minimum-resume epoch is the lineage's. Only
    /// tests use it; production names the epoch it read or carried.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn new_unstepped_for_test(
        lineage: ChangelogLineageV3,
        anchor: ChangelogHistoryPointV3,
        tail: ChangelogHistoryPointV3,
        minimum_resume: ChangelogHistoryPointV3,
    ) -> Result<Self, ChangelogV3Error> {
        Self::new(
            lineage,
            anchor,
            tail,
            minimum_resume,
            lineage.leadership_epoch,
        )
    }

    /// The same history with its minimum resume moved to `floor`, where
    /// `epoch` is the boundary epoch in force (ADR-0403 decision 9).
    /// Reclamation computes `epoch` from the receipts it removes.
    pub fn with_minimum_resume(
        self,
        floor: ChangelogHistoryPointV3,
        epoch: LeadershipEpochV1,
    ) -> Result<Self, ChangelogV3Error> {
        Self::new(self.lineage, self.anchor, self.tail, floor, epoch)
    }

    /// The boundary epoch in force at [`Self::minimum_resume`]: where a
    /// retained walk's epoch-step chain starts (ADR-0403 decision 9).
    #[must_use]
    pub const fn minimum_resume_epoch(self) -> LeadershipEpochV1 {
        self.minimum_resume_epoch
    }
    /// The same roots under another lineage, with no check. Only tests use
    /// it, to forge a store whose lineage disagrees with its history.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub const fn with_lineage_for_test(self, lineage: ChangelogLineageV3) -> Self {
        Self { lineage, ..self }
    }
    /// Exact shared lineage.
    #[must_use]
    pub const fn lineage(self) -> ChangelogLineageV3 {
        self.lineage
    }
    /// Bootstrap-or-later anchor; pre-activation writes have no synthesized tail.
    #[must_use]
    pub const fn anchor(self) -> ChangelogHistoryPointV3 {
        self.anchor
    }
    /// Exact materialized terminal position.
    #[must_use]
    pub const fn tail(self) -> ChangelogHistoryPointV3 {
        self.tail
    }
    /// Earliest resumable position in this retained history.
    #[must_use]
    pub const fn minimum_resume(self) -> ChangelogHistoryPointV3 {
        self.minimum_resume
    }
    /// Computes the counter consistent with this tail, including explicit exhaustion.
    #[must_use]
    pub const fn expected_allocator(self) -> ChangelogTransactionAllocator {
        match self.tail.sequence.checked_next() {
            Some(next) => ChangelogTransactionAllocator::Next(next),
            None => ChangelogTransactionAllocator::Exhausted,
        }
    }
    /// Checks the separately retained counter against the materialized tail.
    /// A journal suffix must be accounted for separately at its published head.
    pub fn validate_allocator(
        self,
        allocator: ChangelogTransactionAllocator,
    ) -> Result<(), ChangelogV3Error> {
        if allocator != self.expected_allocator() {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(())
    }
    /// Verifies one exact tail receipt without trusting a numeric position alone.
    pub fn validate_terminal_receipt(
        self,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<(), ChangelogV3Error> {
        super::frame::validate_receipt_catalog(receipt, self.lineage.catalog_digest())?;
        if receipt.binding().database_id != self.lineage.database_id
            || receipt.binding().history_incarnation != self.lineage.history_incarnation
            || ChangelogHistoryPointV3::from_receipt(receipt)? != self.tail
        {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(())
    }
    /// First-party source/recovery validation over complete borrowed canonical
    /// bytes. It performs the same catalog and terminal checks as owned decode.
    #[doc(hidden)]
    pub fn validate_terminal_canonical_v1(self, bytes: &[u8]) -> Result<(), ChangelogV3Error> {
        let (row, hash) =
            AuthoritativeTransactionV3::inspect_canonical(bytes, self.lineage.catalog_digest())?;
        if row.database_id != self.lineage.database_id
            || row.history_incarnation != self.lineage.history_incarnation
            || ChangelogHistoryPointV3::new(row.sequence, hash, row.covered_frontier) != self.tail
        {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(())
    }

    /// First-party bounded source-chain continuation; complete canonical input
    /// is checked without copying its payloads. This is no durability permit.
    #[doc(hidden)]
    pub fn advance_canonical_v1(self, bytes: &[u8]) -> Result<Self, ChangelogV3Error> {
        let (row, hash) =
            AuthoritativeTransactionV3::inspect_canonical(bytes, self.lineage.catalog_digest())?;
        self.advance_checked(
            row,
            ChangelogHistoryPointV3::new(row.sequence, hash, row.covered_frontier),
        )
    }

    /// Derives an unchanged-or-successful successor value from the original receipt.
    /// The caller persists it only with that receipt in the same engine transaction.
    pub fn advance(self, receipt: &AuthoritativeTransactionV3) -> Result<Self, ChangelogV3Error> {
        self.check_successor(receipt)?;
        self.successor(receipt, receipt.history_hash()?)
    }

    /// [`Self::advance`] for a caller that also persists the canonical receipt
    /// bytes: encodes once and derives the successor's history hash from the
    /// trailing checksum of exactly those bytes, rather than encoding and
    /// hashing the complete receipt a second time.
    pub fn advance_and_encode(
        self,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<(Self, Vec<u8>), ChangelogV3Error> {
        self.check_successor(receipt)?;
        let encoded = receipt.encode()?;
        let history_hash = encoded
            .len()
            .checked_sub(32)
            .and_then(|start| encoded.get(start..))
            .and_then(|tail| <[u8; 32]>::try_from(tail).ok())
            .ok_or(ChangelogV3Error::InvalidEncoding)?;
        Ok((self.successor(receipt, history_hash)?, encoded))
    }

    /// Derives the successor of one epoch-step receipt carrying `step`
    /// (`ADR-0403` decision 1): the tail advances to the receipt and the
    /// lineage moves to the step's epoch, in this one transition. The caller
    /// must have checked that the receipt is the step's canonical receipt.
    pub fn advance_epoch_step(
        self,
        receipt: &AuthoritativeTransactionV3,
        step: &crate::StoredEpochStepAdministrationV1,
    ) -> Result<Self, ChangelogV3Error> {
        if receipt.attribution() != super::ChangelogAttributionV3::EpochStep
            || step.predecessor() != self.tail
        {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        let lineage = step
            .successor_lineage(self.lineage)
            .map_err(|_| ChangelogV3Error::PredecessorMismatch)?;
        let advanced = self.advance(receipt)?;
        Self::new(
            lineage,
            advanced.anchor,
            advanced.tail,
            advanced.minimum_resume,
            advanced.minimum_resume_epoch,
        )
    }

    fn check_successor(self, receipt: &AuthoritativeTransactionV3) -> Result<(), ChangelogV3Error> {
        super::frame::validate_receipt_catalog(receipt, self.lineage.catalog_digest())?;
        self.check_binding(receipt.binding())
    }

    fn check_binding(
        self,
        row: super::AuthoritativeTransactionBindingV3,
    ) -> Result<(), ChangelogV3Error> {
        if row.database_id != self.lineage.database_id
            || row.history_incarnation != self.lineage.history_incarnation
            || row.predecessor != Some(self.tail.sequence)
            || row.predecessor_frontier != self.tail.frontier
            || row.prior_history_hash != self.tail.history_hash
        {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(())
    }

    fn advance_checked(
        self,
        row: super::AuthoritativeTransactionBindingV3,
        point: ChangelogHistoryPointV3,
    ) -> Result<Self, ChangelogV3Error> {
        self.check_binding(row)?;
        Self::new(
            self.lineage,
            self.anchor,
            point,
            self.minimum_resume,
            self.minimum_resume_epoch,
        )
    }

    fn successor(
        self,
        receipt: &AuthoritativeTransactionV3,
        history_hash: [u8; 32],
    ) -> Result<Self, ChangelogV3Error> {
        let row = receipt.binding();
        Self::new(
            self.lineage,
            self.anchor,
            ChangelogHistoryPointV3::new(row.sequence, history_hash, row.covered_frontier),
            self.minimum_resume,
            self.minimum_resume_epoch,
        )
    }
}

/// Follower-local attachment and durable progress, and the instance identity
/// of the store that holds them (ADR-0398 decision 2). Missing metadata is
/// never interpreted as Detached after V3 activation. No network success is
/// inferred. The identity is taken at construction, where a store is first
/// made, and every rewrite carries it forward: no writer can drop or change it.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ReplicationFollowerStateV3 {
    store_instance: StoreInstanceId,
    attached: Option<(
        ChangelogLineageV3,
        ChangelogHistoryPointV3,
        Option<ChangelogHistoryPointV3>,
    )>,
}

impl ReplicationFollowerStateV3 {
    /// Explicit source/local state with no upstream attachment, of the store
    /// `store_instance` names.
    #[must_use]
    pub const fn detached(store_instance: StoreInstanceId) -> Self {
        Self {
            store_instance,
            attached: None,
        }
    }
    /// Checks that acknowledgement cannot outrun or substitute the applied prefix.
    pub fn attached(
        store_instance: StoreInstanceId,
        lineage: ChangelogLineageV3,
        applied: ChangelogHistoryPointV3,
        acknowledged: Option<ChangelogHistoryPointV3>,
    ) -> Result<Self, ChangelogV3Error> {
        if acknowledged.is_some_and(|ack| !ack.precedes_or_equals(applied)) {
            return Err(ChangelogV3Error::PredecessorMismatch);
        }
        Ok(Self {
            store_instance,
            attached: Some((lineage, applied, acknowledged)),
        })
    }
    /// The same store's state with no upstream attachment.
    #[must_use]
    pub const fn into_detached(self) -> Self {
        Self::detached(self.store_instance)
    }
    /// The same store's checked attachment progress.
    pub fn reattached(
        self,
        lineage: ChangelogLineageV3,
        applied: ChangelogHistoryPointV3,
        acknowledged: Option<ChangelogHistoryPointV3>,
    ) -> Result<Self, ChangelogV3Error> {
        Self::attached(self.store_instance, lineage, applied, acknowledged)
    }
    /// The instance identity of the store this state belongs to.
    #[must_use]
    pub const fn store_instance_id(self) -> StoreInstanceId {
        self.store_instance
    }
    /// Returns checked attachment progress, never a serving-readiness permit.
    #[must_use]
    pub const fn attached_state(
        self,
    ) -> Option<(
        ChangelogLineageV3,
        ChangelogHistoryPointV3,
        Option<ChangelogHistoryPointV3>,
    )> {
        self.attached
    }
}

macro_rules! redacted_debug {
    ($($ty:ident),+) => { $(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+ };
}
// The semantic cut Box owns exactly this fixed, Copy-only history state.
// Exhaustive fields and inline Copy checks reject future owning additions.
riffdb_types::inspect_owned_capacity_struct_v1!(ChangelogHistoryStateV3 {
    owned: [],
    inline: [lineage, anchor, tail, minimum_resume, minimum_resume_epoch]
});

redacted_debug!(
    ChangelogLineageV3,
    ChangelogHistoryPointV3,
    ChangelogHistoryStateV3,
    ReplicationFollowerStateV3
);
