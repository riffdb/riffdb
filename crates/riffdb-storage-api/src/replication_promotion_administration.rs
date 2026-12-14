//! Complete cutover evidence, not an offline owner, authorization or readiness permit.
use super::{ReplicationPromotionPhaseV1, ReplicationPromotionReceiptV1};
use crate::{AdministrationSequenceAllocator, StorageValueError};
use riffdb_types::{AdministrationSequence, DualFrontier, ServiceIngressKindV1, Timestamp};

/// Fixed reference to the Audit fact that minted a lineage's history
/// incarnation (ADR-0395 decision 3): the catalog origin or cut fact, or the
/// inheritance fact of the restore or promotion that minted it. A decoded
/// reference is a lookup key only; the native owner reads the named fact and
/// checks its digest, database and incarnation before it confers anything.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PromotionIncarnationFactReferenceV1 {
    administration_sequence: AdministrationSequence,
    canonical_envelope_digest: [u8; 32],
}

impl PromotionIncarnationFactReferenceV1 {
    /// Reconstructs the stored lookup fields without verifying the fact.
    #[must_use]
    pub const fn new(
        administration_sequence: AdministrationSequence,
        canonical_envelope_digest: [u8; 32],
    ) -> Self {
        Self {
            administration_sequence,
            canonical_envelope_digest,
        }
    }
    /// Canonical administration key of the minting fact.
    #[must_use]
    pub const fn administration_sequence(self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// SHA-256 over the referenced fact's complete canonical envelope.
    #[must_use]
    pub const fn canonical_envelope_digest(self) -> [u8; 32] {
        self.canonical_envelope_digest
    }
}

/// New-lineage administration evidence for one exact cutover. The storage owner
/// must atomically persist this value, its start/success service-audit records,
/// the checked lineage stamp and Promotion anchor, after independently proving
/// current authority, authenticated fencing and exclusive drained ownership.
///
/// The embedded external attempt stops at CutoverPending. A database commit is
/// not evidence that subsequent ordinary source validation or external terminal
/// publication completed. Those steps must reconcile with this exact value.
#[derive(Clone, Eq, PartialEq)]
pub struct StoredPromotionAdministrationV1 {
    attempt: ReplicationPromotionReceiptV1,
    timestamp: Timestamp,
    ingress: ServiceIngressKindV1,
    inheritance_sequence: Option<AdministrationSequence>,
    incarnation_fact: Option<PromotionIncarnationFactReferenceV1>,
    started_sequence: AdministrationSequence,
    administration_sequence: AdministrationSequence,
    succeeded_sequence: AdministrationSequence,
    covered_frontier: DualFrontier,
    next_administration: AdministrationSequenceAllocator,
    dropped_cutover_operation_id: Option<riffdb_types::ContractMigrationOperationId>,
    dropped_cutover_candidate_bundle_hash: Option<riffdb_types::ContractBundleHash>,
}

/// Whether a promotion record may carry `ingress`: the `ControlPlane`
/// ingress only on a designation (ADR-0405 decision 5), and a designation
/// only by it or, when an operator's `cluster promote` appended it, by `Grpc`
/// (ADR-0387 Amendment 3 item 6).
const fn designation_ingress_admitted(designated: bool, ingress: ServiceIngressKindV1) -> bool {
    match ingress {
        ServiceIngressKindV1::ControlPlane => designated,
        ServiceIngressKindV1::Grpc => true,
        _ => !designated,
    }
}

impl StoredPromotionAdministrationV1 {
    /// Derives the closed assignment from the checked selection catalog: only
    /// catalog V3 is written (ADR-0399); it reserves inheritance first for a
    /// promotion that mints an incarnation. A V3 lossless switchover
    /// needs the reference to its incarnation's minting fact, which only the
    /// native owner derives, so it is refused here (ADR-0395 decision 3).
    /// Callers cannot select counters, RPO, incarnation or epoch; the native
    /// owner must also verify the actual allocator and source closure.
    pub fn new(
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
    ) -> Result<Self, StorageValueError> {
        if attempt.phase() != ReplicationPromotionPhaseV1::CutoverPending
            || attempt.is_terminal()
            || !matches!(
                ingress,
                ServiceIngressKindV1::Grpc
                    | ServiceIngressKindV1::InProcessTestComparison
                    | ServiceIngressKindV1::ControlPlane
            )
        {
            return Err(StorageValueError::InvalidShape);
        }
        let selection = attempt.selection().ok_or(StorageValueError::InvalidShape)?;
        // ADR-0405 decision 5: the control-plane ingress carries only a
        // designation, which only catalog V3 admits.
        if !designation_ingress_admitted(selection.is_designated(), ingress) {
            return Err(StorageValueError::InvalidShape);
        }
        let catalog = selection.published_lineage().catalog_digest();
        if catalog == crate::AuthoritativeStateCatalogV3.digest() {
            return Self::new_catalog_bound(attempt, timestamp, ingress, None);
        }
        #[cfg(not(any(test, feature = "test-fixtures")))]
        {
            let _ = catalog;
            Err(StorageValueError::IdentityMismatch)
        }
        #[cfg(any(test, feature = "test-fixtures"))]
        Self::new_reserved_catalog_v2(attempt, timestamp, ingress, catalog)
    }

    /// The frozen catalog V2 assignment (start, control, success). Catalog V2
    /// is reserved (ADR-0399): only tests construct this revision-1 record.
    #[cfg(any(test, feature = "test-fixtures"))]
    fn new_reserved_catalog_v2(
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
        catalog: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        if catalog != crate::AuthoritativeStateCatalogV2.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let selection = attempt.selection().ok_or(StorageValueError::InvalidShape)?;
        let applied = selection.applied().frontier();
        let first = match applied.administration() {
            Some(previous) => previous
                .checked_next()
                .ok_or(StorageValueError::SizeOverflow)?,
            None => AdministrationSequence::first(),
        };
        let allocation = AdministrationSequenceAllocator::next(first)
            .allocate_consecutive(3)
            .map_err(|_| StorageValueError::SizeOverflow)?;
        let [
            started_sequence,
            administration_sequence,
            succeeded_sequence,
        ] = allocation.assigned()
        else {
            return Err(StorageValueError::InvalidShape);
        };
        Ok(Self {
            attempt,
            timestamp,
            ingress,
            inheritance_sequence: None,
            incarnation_fact: None,
            started_sequence: *started_sequence,
            administration_sequence: *administration_sequence,
            succeeded_sequence: *succeeded_sequence,
            covered_frontier: DualFrontier::new(applied.application(), Some(*succeeded_sequence)),
            next_administration: allocation.next(),
            dropped_cutover_operation_id: None,
            dropped_cutover_candidate_bundle_hash: None,
        })
    }

    /// Derives the closed V3 allocation from the checked selection alone
    /// (ADR-0395 decision 2): a promotion whose published incarnation is
    /// higher than its source's allocates inheritance, start, control and
    /// success and carries no incarnation-fact reference; a lossless
    /// switchover keeps the incarnation, allocates start, control and success
    /// and must carry the reference. The separate inheritance Audit fact,
    /// the reference's target and complete source closure must be checked and
    /// persisted by the native owner in the same Promotion commit.
    pub fn new_catalog_bound(
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
        incarnation_fact: Option<PromotionIncarnationFactReferenceV1>,
    ) -> Result<Self, StorageValueError> {
        if attempt.phase() != ReplicationPromotionPhaseV1::CutoverPending
            || attempt.is_terminal()
            || !matches!(
                ingress,
                ServiceIngressKindV1::Grpc
                    | ServiceIngressKindV1::InProcessTestComparison
                    | ServiceIngressKindV1::ControlPlane
            )
        {
            return Err(StorageValueError::InvalidShape);
        }
        let selection = attempt.selection().ok_or(StorageValueError::InvalidShape)?;
        // ADR-0405 decision 5: the control-plane ingress carries only a
        // designation, which arrives by it or, for an operator's `cluster
        // promote`, by gRPC (ADR-0387 Amendment 3 item 6).
        if !designation_ingress_admitted(selection.is_designated(), ingress) {
            return Err(StorageValueError::InvalidShape);
        }
        let catalog = crate::AuthoritativeStateCatalogV3.digest();
        let source = selection.source_history().lineage();
        if selection.published_lineage().catalog_digest() != catalog
            || source.catalog_digest() != catalog
            || selection
                .evidence()
                .primary_fence()
                .is_some_and(|fenced| fenced.fence().lineage().catalog_digest() != catalog)
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let keeps_incarnation =
            selection.published_lineage().history_incarnation() == source.history_incarnation();
        if keeps_incarnation != selection.is_lossless_switchover()
            || keeps_incarnation != incarnation_fact.is_some()
        {
            return Err(StorageValueError::InvalidShape);
        }
        let applied = selection.applied().frontier();
        let first = match applied.administration() {
            Some(previous) => previous
                .checked_next()
                .ok_or(StorageValueError::SizeOverflow)?,
            None => AdministrationSequence::first(),
        };
        let allocation = AdministrationSequenceAllocator::next(first)
            .allocate_consecutive(if keeps_incarnation { 3 } else { 4 })
            .map_err(|_| StorageValueError::SizeOverflow)?;
        let (inheritance_sequence, started_sequence, administration_sequence, succeeded_sequence) =
            match allocation.assigned() {
                [started, control, succeeded] if keeps_incarnation => {
                    (None, *started, *control, *succeeded)
                }
                [inheritance, started, control, succeeded] if !keeps_incarnation => {
                    (Some(*inheritance), *started, *control, *succeeded)
                }
                _ => return Err(StorageValueError::InvalidShape),
            };
        Ok(Self {
            attempt,
            timestamp,
            ingress,
            inheritance_sequence,
            incarnation_fact,
            started_sequence,
            administration_sequence,
            succeeded_sequence,
            covered_frontier: DualFrontier::new(applied.application(), Some(succeeded_sequence)),
            next_administration: allocation.next(),
            dropped_cutover_operation_id: None,
            dropped_cutover_candidate_bundle_hash: None,
        })
    }

    /// Records the held cutover dropped by an accepted-loss promotion
    /// (`ADR-0380` decision 15).
    #[must_use]
    pub const fn with_dropped_cutover(
        mut self,
        operation_id: riffdb_types::ContractMigrationOperationId,
        candidate_bundle_hash: Option<riffdb_types::ContractBundleHash>,
    ) -> Self {
        self.dropped_cutover_operation_id = Some(operation_id);
        self.dropped_cutover_candidate_bundle_hash = candidate_bundle_hash;
        self
    }

    /// Operation ID of the held cutover dropped by an accepted-loss promotion, if any.
    #[must_use]
    pub const fn dropped_cutover_operation_id(
        &self,
    ) -> Option<riffdb_types::ContractMigrationOperationId> {
        self.dropped_cutover_operation_id
    }

    /// Candidate bundle hash of the dropped held cutover, if known to the target.
    #[must_use]
    pub const fn dropped_cutover_candidate_bundle_hash(
        &self,
    ) -> Option<riffdb_types::ContractBundleHash> {
        self.dropped_cutover_candidate_bundle_hash
    }

    /// Reconstructs only a checked V3 control assignment: the stored control
    /// sequence must equal the one the selection's derived count implies.
    pub fn from_catalog_bound_canonical_parts(
        administration_sequence: AdministrationSequence,
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
        incarnation_fact: Option<PromotionIncarnationFactReferenceV1>,
    ) -> Result<Self, StorageValueError> {
        let value = Self::new_catalog_bound(attempt, timestamp, ingress, incarnation_fact)?;
        if value.administration_sequence != administration_sequence {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(value)
    }

    /// Rechecks the redundant stored control sequence through the same complete
    /// allocation. No decoder may reinterpret an existing result on overflow.
    pub fn from_canonical_parts(
        administration_sequence: AdministrationSequence,
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
    ) -> Result<Self, StorageValueError> {
        let value = Self::new(attempt, timestamp, ingress)?;
        if value.administration_sequence != administration_sequence {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(value)
    }

    /// Exact authenticated attempt and immutable selection before possible cutover.
    #[must_use]
    pub const fn attempt(&self) -> &ReplicationPromotionReceiptV1 {
        &self.attempt
    }
    /// Final authorization/audit sample, independent of the initial attempt time.
    #[must_use]
    pub const fn timestamp(&self) -> Timestamp {
        self.timestamp
    }
    /// Operator transport identity; MCP is never a promotion ingress.
    #[must_use]
    pub const fn ingress(&self) -> ServiceIngressKindV1 {
        self.ingress
    }
    /// Separate V3 source-inheritance fact immediately before Started.
    /// Legacy V2-catalog promotion has no inheritance item and returns None.
    #[must_use]
    pub const fn inheritance_sequence(&self) -> Option<AdministrationSequence> {
        self.inheritance_sequence
    }

    /// The fact that minted this lineage's incarnation, present exactly on a
    /// catalog V3 lossless switchover (ADR-0395 decision 3).
    #[must_use]
    pub const fn incarnation_fact(&self) -> Option<PromotionIncarnationFactReferenceV1> {
        self.incarnation_fact
    }

    /// New-lineage normal service-audit start, immediately before this control row.
    #[must_use]
    pub const fn started_sequence(&self) -> AdministrationSequence {
        self.started_sequence
    }
    /// Exact cutover control sequence, never the source fence's sequence.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// Normal service-audit cutover success, immediately after this control row.
    #[must_use]
    pub const fn succeeded_sequence(&self) -> AdministrationSequence {
        self.succeeded_sequence
    }
    /// Unchanged application head and every assigned administration item.
    #[must_use]
    pub const fn covered_frontier(&self) -> DualFrontier {
        self.covered_frontier
    }
    /// Exact post-cutover allocator, including explicit exhaustion at the boundary.
    #[must_use]
    pub const fn next_administration(&self) -> AdministrationSequenceAllocator {
        self.next_administration
    }

    /// Reconstructs the exact ordinary service-audit pair committed with cutover.
    /// It records physical cutover success; readiness still requires validation
    /// and external receipt reconciliation by the runtime owner.
    pub fn service_audits(
        &self,
    ) -> Result<[crate::StoredServiceAuditRecordV1; 2], StorageValueError> {
        use riffdb_types::{
            ServiceAuditLinkV1 as Link, ServiceAuditPhaseV1 as Phase,
            ServiceAuditTargetV1 as Target, ServiceAuditTargetsV1, ServiceOperationV1,
        };
        let make = |sequence, phase, link| {
            crate::StoredServiceAuditRecordV1::from_stored_parts(
                sequence,
                self.attempt.request_id(),
                self.timestamp,
                ServiceOperationV1::PromoteFollower,
                phase,
                Some(self.attempt.principal().clone()),
                self.ingress,
                ServiceAuditTargetsV1::new([Target::ReplicationFollower(
                    self.attempt.request().target(),
                )])
                .map_err(|_| StorageValueError::InvalidShape)?,
                self.attempt.approval_id().cloned(),
                link,
            )
        };
        Ok([
            make(self.started_sequence, Phase::Started, Link::None)?,
            make(
                self.succeeded_sequence,
                Phase::Succeeded,
                Link::ControlPlane {
                    administration_sequence: self.administration_sequence,
                },
            )?,
        ])
    }

    /// Binds a normal source-mode retry result to this original control row.
    /// Each new invocation retains its own freshly authenticated principal and
    /// approval; this target/link check never authorizes that invocation.
    #[must_use]
    pub fn matches_service_result(
        &self,
        operation: riffdb_types::ServiceOperationV1,
        targets: &riffdb_types::ServiceAuditTargetsV1,
    ) -> bool {
        operation == riffdb_types::ServiceOperationV1::PromoteFollower
            && matches!(targets.as_slice(), [riffdb_types::ServiceAuditTargetV1::ReplicationFollower(target)]
                if *target == self.attempt.request().target())
    }
}

impl std::fmt::Debug for StoredPromotionAdministrationV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoredPromotionAdministrationV1([redacted])")
    }
}
