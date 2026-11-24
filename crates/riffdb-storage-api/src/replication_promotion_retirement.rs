//! Audited retirement of one exact promotion control record (`ADR-0379`).
//!
//! A value of this type is evidence only. Constructing or decoding it proves
//! neither that the promoted source was validated nor that the external attempt
//! was joined; the exclusive storage owner establishes both before it writes
//! the record, and every reader rechecks the binding to the retained control row.
use super::StoredPromotionAdministrationV1;
use crate::{ChangelogHistoryPointV3, ChangelogLineageV3, StorageValueError};
use riffdb_types::{AdministrationSequence, ReplicationPromotionOperationId, RequestId, Timestamp};
use sha2::{Digest, Sha256};

/// How the external promotion attempt was joined when the retirement was written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptEvidenceV1 {
    /// The exact `Succeeded` external receipt was present and matched.
    Joined,
    /// The receipt ledger was lost and an operator explicitly accepted that
    /// during the offline conversion (`ADR-0379` decision 13).
    AbsentAccepted,
}

/// The retirement of exactly one promotion control row of one lineage.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct StoredPromotionRetirementAdministrationV1 {
    administration_sequence: AdministrationSequence,
    lineage: ChangelogLineageV3,
    observed: ChangelogHistoryPointV3,
    control_sequence: AdministrationSequence,
    control_record_sha256: [u8; 32],
    operation_id: ReplicationPromotionOperationId,
    request_id: RequestId,
    timestamp: Timestamp,
    receipt_evidence: PromotionReceiptEvidenceV1,
}

impl std::fmt::Debug for StoredPromotionRetirementAdministrationV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StoredPromotionRetirementAdministrationV1([redacted])")
    }
}

impl StoredPromotionRetirementAdministrationV1 {
    /// SHA-256 of one complete stored promotion control-row envelope.
    #[must_use]
    pub fn control_digest(stored_control_envelope: &[u8]) -> [u8; 32] {
        Sha256::digest(stored_control_envelope).into()
    }

    /// The catalog V3 lineage a retirement of `control` is written under: the
    /// promotion's own lineage, or, for a promotion committed on catalog V2 and
    /// carried across ADR-0384's cut, that lineage with the catalog V3 digest,
    /// since the cut changes nothing else of a lineage (ADR-0384 decision 12).
    pub fn lineage_for_control(
        control: &StoredPromotionAdministrationV1,
    ) -> Result<ChangelogLineageV3, StorageValueError> {
        let lineage = control
            .attempt()
            .selection()
            .ok_or(StorageValueError::InvalidShape)?
            .published_lineage();
        let catalog = lineage.catalog_digest();
        if catalog != crate::AuthoritativeStateCatalogV3.digest()
            && catalog != crate::AuthoritativeStateCatalogV2.digest()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            crate::AuthoritativeStateCatalogV3.digest(),
        )
        .map_err(|_| StorageValueError::IdentityMismatch)
    }

    /// Derives the only retirement of `control` that can follow `observed`.
    ///
    /// `stored_control_envelope` is the control row exactly as retained in the
    /// Audit namespace. The record takes the next administration sequence after
    /// `observed`, which must already cover the promotion's terminal audit. Its
    /// lineage is [`Self::lineage_for_control`], and its timestamp, operation
    /// and request identities are the embedded external attempt's, so a retry
    /// reconstructs identical bytes.
    pub fn for_control(
        control: &StoredPromotionAdministrationV1,
        stored_control_envelope: &[u8],
        observed: ChangelogHistoryPointV3,
        receipt_evidence: PromotionReceiptEvidenceV1,
    ) -> Result<Self, StorageValueError> {
        let lineage = Self::lineage_for_control(control)?;
        let previous = observed
            .frontier()
            .administration()
            .ok_or(StorageValueError::InvalidShape)?;
        if previous < control.succeeded_sequence() {
            return Err(StorageValueError::InvalidShape);
        }
        Self::from_canonical_parts(
            previous
                .checked_next()
                .ok_or(StorageValueError::SizeOverflow)?,
            lineage,
            observed,
            control.administration_sequence(),
            Self::control_digest(stored_control_envelope),
            control.attempt().request().operation_id(),
            control.attempt().request_id(),
            control.attempt().timestamp(),
            receipt_evidence,
        )
    }

    /// Reconstructs decoded evidence through the same closed shape checks.
    #[allow(clippy::too_many_arguments)]
    pub fn from_canonical_parts(
        administration_sequence: AdministrationSequence,
        lineage: ChangelogLineageV3,
        observed: ChangelogHistoryPointV3,
        control_sequence: AdministrationSequence,
        control_record_sha256: [u8; 32],
        operation_id: ReplicationPromotionOperationId,
        request_id: RequestId,
        timestamp: Timestamp,
        receipt_evidence: PromotionReceiptEvidenceV1,
    ) -> Result<Self, StorageValueError> {
        // Retirement is written on catalog V3 only (ADR-0379 decision 1).
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV3.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        // The control row is followed by its terminal service audit, so the
        // earliest retirement is two sequences after the control row, and it
        // is always the direct successor of the administration head it observed.
        let terminal = control_sequence
            .checked_next()
            .ok_or(StorageValueError::SizeOverflow)?;
        if administration_sequence <= terminal
            || observed
                .frontier()
                .administration()
                .and_then(AdministrationSequence::checked_next)
                != Some(administration_sequence)
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            administration_sequence,
            lineage,
            observed,
            control_sequence,
            control_record_sha256,
            operation_id,
            request_id,
            timestamp,
            receipt_evidence,
        })
    }

    /// The record's own administration sequence.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }

    /// The catalog V3 lineage the retirement was written under.
    #[must_use]
    pub const fn lineage(&self) -> ChangelogLineageV3 {
        self.lineage
    }

    /// The history point the retirement transaction succeeds.
    #[must_use]
    pub const fn observed(&self) -> ChangelogHistoryPointV3 {
        self.observed
    }

    /// The administration sequence of the retired promotion control row.
    #[must_use]
    pub const fn control_sequence(&self) -> AdministrationSequence {
        self.control_sequence
    }

    /// SHA-256 of the complete stored control-row envelope.
    #[must_use]
    pub const fn control_record_sha256(&self) -> &[u8; 32] {
        &self.control_record_sha256
    }

    /// The promotion's stable operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ReplicationPromotionOperationId {
        self.operation_id
    }

    /// The request identity of the committed promotion invocation.
    #[must_use]
    pub const fn request_id(&self) -> RequestId {
        self.request_id
    }

    /// The external attempt's timestamp, as embedded in the control row.
    #[must_use]
    pub const fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// How the external attempt was joined.
    #[must_use]
    pub const fn receipt_evidence(&self) -> PromotionReceiptEvidenceV1 {
        self.receipt_evidence
    }

    /// Whether this record retires exactly `control` as retained in
    /// `stored_control_envelope`. Position is checked by the storage owner.
    #[must_use]
    pub fn retires(
        &self,
        control: &StoredPromotionAdministrationV1,
        stored_control_envelope: &[u8],
    ) -> bool {
        Self::lineage_for_control(control).is_ok_and(|lineage| lineage == self.lineage)
            && control.administration_sequence() == self.control_sequence
            && control.attempt().request().operation_id() == self.operation_id
            && control.attempt().request_id() == self.request_id
            && control.attempt().timestamp() == self.timestamp
            && self.administration_sequence > control.succeeded_sequence()
            && Self::control_digest(stored_control_envelope) == self.control_record_sha256
    }
}
