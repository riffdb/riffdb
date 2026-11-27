//! One epoch step of a continued designation (`ADR-0403`).
//!
//! A `Continue` designee reaches its designated epoch only through this one
//! receipt at its designation's anchor. A value of this type is evidence only:
//! constructing or decoding it grants no leadership, and the storage owner
//! rechecks every binding against the retained history before it writes or
//! applies one.
use crate::control_store::{ControlClusterIdV1, ControlDesignationAnchorV1};
use crate::{ChangelogHistoryPointV3, ChangelogLineageV3, StorageValueError};
use riffdb_types::{AdministrationSequence, DatabaseId, LeadershipEpochV1};
use sha2::{Digest, Sha256};

const DESIGNATION_DOMAIN: &[u8] = b"riffdb.control.epoch-step-designation.v1\0";

/// The designation digest an epoch step records (`ADR-0403` decision 2):
/// SHA-256 over a domain tag, the cluster id, the designation epoch, the
/// anchor (epoch, sequence, incarnation as big-endian `u64`, then its history
/// hash) and the designation's reports digest.
#[must_use]
pub fn epoch_step_designation_digest_v1(
    cluster_id: ControlClusterIdV1,
    designation_epoch: LeadershipEpochV1,
    anchor: &ControlDesignationAnchorV1,
    reports_digest: &[u8; 32],
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DESIGNATION_DOMAIN);
    hasher.update(cluster_id.as_bytes());
    hasher.update(designation_epoch.get().to_be_bytes());
    hasher.update(anchor.leadership_epoch.to_be_bytes());
    hasher.update(anchor.transaction_sequence.to_be_bytes());
    hasher.update(anchor.history_incarnation.to_be_bytes());
    hasher.update(anchor.history_hash);
    hasher.update(reports_digest);
    hasher.finalize().into()
}

/// One epoch step from `from_epoch` to `to_epoch` at an exact history point.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct StoredEpochStepAdministrationV1 {
    administration_sequence: AdministrationSequence,
    database_id: DatabaseId,
    history_incarnation: u64,
    from_epoch: LeadershipEpochV1,
    to_epoch: LeadershipEpochV1,
    predecessor: ChangelogHistoryPointV3,
    designation_digest: [u8; 32],
}

impl std::fmt::Debug for StoredEpochStepAdministrationV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StoredEpochStepAdministrationV1([redacted])")
    }
}

impl StoredEpochStepAdministrationV1 {
    /// The only step of `lineage` to `to_epoch` that can follow `anchor`, the
    /// store's tail: catalog V3 only, a strictly higher epoch, and the next
    /// administration sequence after the anchor's.
    pub fn at_anchor(
        lineage: ChangelogLineageV3,
        anchor: ChangelogHistoryPointV3,
        to_epoch: LeadershipEpochV1,
        designation_digest: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV3.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let administration_sequence = anchor
            .frontier()
            .administration()
            .ok_or(StorageValueError::InvalidShape)?
            .checked_next()
            .ok_or(StorageValueError::SizeOverflow)?;
        Self::from_canonical_parts(
            administration_sequence,
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            to_epoch,
            anchor,
            designation_digest,
        )
    }

    /// Reconstructs decoded evidence through the same closed shape checks.
    pub fn from_canonical_parts(
        administration_sequence: AdministrationSequence,
        database_id: DatabaseId,
        history_incarnation: u64,
        from_epoch: LeadershipEpochV1,
        to_epoch: LeadershipEpochV1,
        predecessor: ChangelogHistoryPointV3,
        designation_digest: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        // A step moves strictly up (decision 3) and is the direct successor of
        // the administration head it observed.
        if history_incarnation == 0
            || to_epoch <= from_epoch
            || predecessor
                .frontier()
                .administration()
                .and_then(AdministrationSequence::checked_next)
                != Some(administration_sequence)
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            administration_sequence,
            database_id,
            history_incarnation,
            from_epoch,
            to_epoch,
            predecessor,
            designation_digest,
        })
    }

    /// The record's own administration sequence.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }

    /// The database the step belongs to.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// The incarnation the step keeps.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// The lineage epoch the step leaves.
    #[must_use]
    pub const fn from_epoch(&self) -> LeadershipEpochV1 {
        self.from_epoch
    }

    /// The lineage epoch the step reaches.
    #[must_use]
    pub const fn to_epoch(&self) -> LeadershipEpochV1 {
        self.to_epoch
    }

    /// The designation's anchor, the history point the step succeeds.
    #[must_use]
    pub const fn predecessor(&self) -> ChangelogHistoryPointV3 {
        self.predecessor
    }

    /// The designation digest.
    #[must_use]
    pub const fn designation_digest(&self) -> &[u8; 32] {
        &self.designation_digest
    }

    /// Whether this step leaves exactly `lineage`: same database, incarnation
    /// and catalog V3, from its epoch.
    #[must_use]
    pub fn leaves(&self, lineage: ChangelogLineageV3) -> bool {
        lineage.catalog_digest() == crate::AuthoritativeStateCatalogV3.digest()
            && lineage.database_id() == self.database_id
            && lineage.history_incarnation() == self.history_incarnation
            && lineage.leadership_epoch() == self.from_epoch
    }

    /// The lineage the step reaches from `lineage`, which it must leave.
    pub fn successor_lineage(
        &self,
        lineage: ChangelogLineageV3,
    ) -> Result<ChangelogLineageV3, StorageValueError> {
        if !self.leaves(lineage) {
            return Err(StorageValueError::IdentityMismatch);
        }
        ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation(),
            self.to_epoch,
            lineage.catalog_digest(),
        )
        .map_err(|_| StorageValueError::IdentityMismatch)
    }
}

/// What a `Continue` designee asks its store to write (`ADR-0403` decision
/// 3): one step to `to_epoch` exactly at `anchor`, the designation's anchor.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct EpochStepRequestV1 {
    /// The designation's epoch.
    pub to_epoch: LeadershipEpochV1,
    /// The incarnation the designation's anchor names.
    pub history_incarnation: u64,
    /// The designation's anchor: sequence and history hash of the store's
    /// tail the step must succeed.
    pub anchor_sequence: crate::ChangelogTransactionSequence,
    /// The anchor's history hash.
    pub anchor_hash: [u8; 32],
    /// [`epoch_step_designation_digest_v1`] of the designation.
    pub designation_digest: [u8; 32],
}

impl std::fmt::Debug for EpochStepRequestV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EpochStepRequestV1")
            .field("to_epoch", &self.to_epoch)
            .finish_non_exhaustive()
    }
}

/// Why a store refused an epoch step, with no byte written (decision 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EpochStepRefusalV1 {
    /// The store's tail is not the designation's anchor.
    TailNotAnchor,
    /// The store's lineage epoch is at or above the designated epoch and no
    /// step to it from this anchor is retained.
    EpochNotBelow,
    /// The store's incarnation is not the anchor's.
    IncarnationMismatch,
    /// The store's admission is fenced.
    Fenced,
    /// The store is an attached follower.
    AttachedFollower,
    /// The store is not catalog V3.
    NotCatalogV3,
    /// At the coordinator, under the writer lock, the node no longer leads
    /// the designated epoch with its own designation applied, or its vote
    /// maps above it (`ADR-0403` decision 3). Nothing was written.
    NotDesignated,
}

/// The outcome of one epoch-step request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EpochStepOutcomeV1 {
    /// The step was written; the store's lineage epoch is now the designated one.
    Stepped(StoredEpochStepAdministrationV1),
    /// The store already holds exactly this step (decision 5, restart).
    AlreadyStepped(StoredEpochStepAdministrationV1),
    /// Nothing was written.
    Refused(EpochStepRefusalV1),
}

impl EpochStepOutcomeV1 {
    /// The store's lineage epoch after the request, when it reached the
    /// designated epoch.
    #[must_use]
    pub const fn stepped_epoch(&self) -> Option<LeadershipEpochV1> {
        match self {
            Self::Stepped(step) | Self::AlreadyStepped(step) => Some(step.to_epoch),
            Self::Refused(_) => None,
        }
    }
}

/// The internal port a store writes an epoch step through, under the
/// coordinator's sole-writer barrier (decision 3). No caller supplies a
/// mutation; the store derives the one receipt from the request.
pub trait EpochStepPort {
    /// Writes, finds or refuses the step `request` names.
    fn step_epoch(
        &self,
        request: EpochStepRequestV1,
    ) -> Result<EpochStepOutcomeV1, crate::StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ChangelogTransactionSequence;
    use riffdb_types::DualFrontier;

    fn epoch(value: u64) -> LeadershipEpochV1 {
        LeadershipEpochV1::new(value).unwrap()
    }

    fn lineage(catalog: [u8; 32]) -> ChangelogLineageV3 {
        ChangelogLineageV3::new_with_catalog(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x71; 10]).unwrap(),
            3,
            epoch(2),
            catalog,
        )
        .unwrap()
    }

    fn anchor() -> ChangelogHistoryPointV3 {
        ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(9).unwrap(),
            [0x11; 32],
            DualFrontier::new(None, AdministrationSequence::new(4)),
        )
    }

    // req: CPC-027
    #[test]
    fn a_step_moves_strictly_up_at_the_next_administration_sequence_on_catalog_v3_only() {
        let v3 = lineage(crate::AuthoritativeStateCatalogV3.digest());
        let step =
            StoredEpochStepAdministrationV1::at_anchor(v3, anchor(), epoch(7), [1; 32]).unwrap();
        assert_eq!(step.administration_sequence().get(), 5);
        assert_eq!(step.from_epoch(), epoch(2));
        assert_eq!(step.to_epoch(), epoch(7));
        assert_eq!(
            step.successor_lineage(v3).unwrap().leadership_epoch(),
            epoch(7)
        );
        // A step to the same or a lower epoch, or on another catalog, is refused.
        for to in [1, 2] {
            assert!(
                StoredEpochStepAdministrationV1::at_anchor(v3, anchor(), epoch(to), [1; 32])
                    .is_err()
            );
        }
        assert!(
            StoredEpochStepAdministrationV1::at_anchor(
                lineage(crate::AuthoritativeStateCatalogV2.digest()),
                anchor(),
                epoch(7),
                [1; 32],
            )
            .is_err()
        );
        // It never applies to a lineage it does not leave.
        let stepped = step.successor_lineage(v3).unwrap();
        assert!(step.successor_lineage(stepped).is_err());
    }
}
