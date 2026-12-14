//! Designation fence evidence (`ADR-0405` decision 1): a committed `Fork`
//! designation of this node is the fence, so no record from the old primary
//! is needed. A value of this type is evidence only: constructing or decoding
//! it grants no leadership, and the daemon checks it against its applied
//! control state before drain and again before `Selected` (decision 3).
use std::collections::BTreeMap;

use crate::control_store::{
    ControlClusterIdV1, ControlDesignationAnchorV1, ControlNodeIdV1, ControlReportDigestInputV1,
    MAX_CONTROL_MEMBERS_V1, control_reports_digest_v1,
};
use crate::{
    AuthoritativeStateCatalogV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
    PrimaryFenceSourceEvidenceV1, ReplicationSourceHoldIdV1, StorageValueError,
    epoch_step_designation_digest_v1,
};
use riffdb_types::LeadershipEpochV1;

/// The committed `Fork` designation of the promoted node at epoch E, the
/// frontier reports its ranking used, and the designee's retained history at
/// drain, whose tail, lineage epoch and incarnation are the anchor.
#[derive(Clone, Eq, PartialEq)]
pub struct DesignationFenceEvidenceV1 {
    cluster_id: ControlClusterIdV1,
    designee: ControlNodeIdV1,
    epoch: LeadershipEpochV1,
    hold_id: ReplicationSourceHoldIdV1,
    reports: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
    source_history: ChangelogHistoryStateV3,
}

impl DesignationFenceEvidenceV1 {
    /// Checks the closed shape: catalog V3, E above the lineage epoch, the
    /// designee's report equal to the anchor, no report above the anchor by
    /// (epoch, sequence), and between one and `MAX_CONTROL_MEMBERS_V1`
    /// reports. Every decode reconstructs through this same constructor.
    pub fn new(
        cluster_id: ControlClusterIdV1,
        designee: ControlNodeIdV1,
        epoch: LeadershipEpochV1,
        hold_id: ReplicationSourceHoldIdV1,
        reports: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
        source_history: ChangelogHistoryStateV3,
    ) -> Result<Self, StorageValueError> {
        let lineage = source_history.lineage();
        if lineage.catalog_digest() != AuthoritativeStateCatalogV3.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        if reports.is_empty() || reports.len() > MAX_CONTROL_MEMBERS_V1 {
            return Err(StorageValueError::InvalidShape);
        }
        if epoch <= lineage.leadership_epoch() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let anchor = anchor_of(&source_history);
        let own = reports
            .get(&designee)
            .ok_or(StorageValueError::IdentityMismatch)?;
        let direct_match = own.leadership_epoch == anchor.leadership_epoch
            && own.transaction_sequence == anchor.transaction_sequence
            && own.history_incarnation == anchor.history_incarnation
            && own.history_hash == anchor.history_hash;
        // ADR-0380 decision 14 (ADR-0387 annex 4.2): a designee whose ranked
        // report carried `prepared_cutover = Some((_, C_hash))` at `P` commits
        // `C` in its drain before designation, so its drained anchor is
        // `(P + 1, C_hash)` while `reports` retains the ranked report at `P`.
        let prepared_drain_match = own
            .prepared_cutover
            .is_some_and(|(_, cutover_hash)| cutover_hash == anchor.history_hash)
            && own.leadership_epoch == anchor.leadership_epoch
            && own.history_incarnation == anchor.history_incarnation
            && own.transaction_sequence.checked_add(1) == Some(anchor.transaction_sequence);
        if !direct_match && !prepared_drain_match {
            return Err(StorageValueError::IdentityMismatch);
        }
        let at_anchor = (anchor.leadership_epoch, anchor.transaction_sequence);
        if reports
            .values()
            .any(|report| (report.leadership_epoch, report.transaction_sequence) > at_anchor)
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            cluster_id,
            designee,
            epoch,
            hold_id,
            reports,
            source_history,
        })
    }

    /// The cluster whose control plane committed the designation.
    #[must_use]
    pub const fn cluster_id(&self) -> ControlClusterIdV1 {
        self.cluster_id
    }
    /// The designated node, this node.
    #[must_use]
    pub const fn designee(&self) -> ControlNodeIdV1 {
        self.designee
    }
    /// The designation epoch E, the epoch the promotion publishes.
    #[must_use]
    pub const fn epoch(&self) -> LeadershipEpochV1 {
        self.epoch
    }
    /// The hold of the promoted follower's registration.
    #[must_use]
    pub const fn hold_id(&self) -> ReplicationSourceHoldIdV1 {
        self.hold_id
    }
    /// Every frontier report the designation's ranking used, by node id.
    #[must_use]
    pub const fn reports(&self) -> &BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1> {
        &self.reports
    }
    /// The designee's retained history at drain.
    #[must_use]
    pub const fn source_history(&self) -> ChangelogHistoryStateV3 {
        self.source_history
    }
    /// The drained point: the retained history's tail, the anchor.
    #[must_use]
    pub const fn applied(&self) -> ChangelogHistoryPointV3 {
        self.source_history.tail()
    }
    /// The designation's anchor as the control log records it.
    #[must_use]
    pub fn anchor(&self) -> ControlDesignationAnchorV1 {
        anchor_of(&self.source_history)
    }
    /// `control_reports_digest_v1` of the reports.
    #[must_use]
    pub fn reports_digest(&self) -> [u8; 32] {
        control_reports_digest_v1(&self.reports)
    }
    /// The `ADR-0403` decision 2 designation digest.
    #[must_use]
    pub fn designation_digest(&self) -> [u8; 32] {
        epoch_step_designation_digest_v1(
            self.cluster_id,
            self.epoch,
            &self.anchor(),
            &self.reports_digest(),
        )
    }
}

fn anchor_of(history: &ChangelogHistoryStateV3) -> ControlDesignationAnchorV1 {
    let lineage = history.lineage();
    let tail = history.tail();
    ControlDesignationAnchorV1 {
        leadership_epoch: lineage.leadership_epoch().get(),
        transaction_sequence: tail.sequence().get(),
        history_incarnation: lineage.history_incarnation(),
        history_hash: tail.history_hash(),
    }
}

impl std::fmt::Debug for DesignationFenceEvidenceV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DesignationFenceEvidenceV1([redacted])")
    }
}

/// The fence proof a promotion selection carries (`ADR-0405` decision 1).
#[derive(Clone, Eq, PartialEq)]
pub enum ReplicationPromotionEvidenceV1 {
    /// The old primary's own fence record, read from it.
    PrimaryFence(Box<PrimaryFenceSourceEvidenceV1>),
    /// A committed `Fork` designation of the promoted node.
    Designation(Box<DesignationFenceEvidenceV1>),
}

impl ReplicationPromotionEvidenceV1 {
    /// The drained point the promotion publishes from.
    #[must_use]
    pub fn applied(&self) -> ChangelogHistoryPointV3 {
        match self {
            Self::PrimaryFence(evidence) => evidence.applied(),
            Self::Designation(evidence) => evidence.applied(),
        }
    }
    /// The source history the promotion succeeds.
    #[must_use]
    pub fn source_history(&self) -> ChangelogHistoryStateV3 {
        match self {
            Self::PrimaryFence(evidence) => evidence.source_history(),
            Self::Designation(evidence) => evidence.source_history(),
        }
    }
    /// Application-sequence loss: a designation's is 0 (decision 2).
    #[must_use]
    pub fn application_rpo(&self) -> u64 {
        match self {
            Self::PrimaryFence(evidence) => evidence.application_rpo(),
            Self::Designation(_) => 0,
        }
    }
    /// The primary fence evidence, when this is one.
    #[must_use]
    pub fn primary_fence(&self) -> Option<&PrimaryFenceSourceEvidenceV1> {
        match self {
            Self::PrimaryFence(evidence) => Some(evidence),
            Self::Designation(_) => None,
        }
    }
    /// The designation evidence, when this is one.
    #[must_use]
    pub const fn designation(&self) -> Option<&DesignationFenceEvidenceV1> {
        match self {
            Self::PrimaryFence(_) => None,
            Self::Designation(evidence) => Some(evidence),
        }
    }
}

impl std::fmt::Debug for ReplicationPromotionEvidenceV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationPromotionEvidenceV1([redacted])")
    }
}
