//! Exact committed recovery. No path here can perform a new promotion cutover.
use super::*;
use crate::error::{codec_error, precommit_storage_error, table_error, transaction_error};
use crate::promotion_cutover::{corrupt, history_in, validate_record};
use redb::ReadableDatabase;
use riffdb_storage_api::{
    ChangelogPublicationPort, ReplicationPromotionPhaseV1 as Phase,
    ReplicationPromotionStepV1 as Step, StoredPromotionAdministrationV1 as Record, proto_codec::*,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[path = "promotion_restore_reconciliation.rs"]
mod restored;

/// One bounded exact terminal receipt, minted only after this owner's complete
/// committed-source reconciliation. It retains no engine or publication pin and
/// grants neither source readiness nor an operation's independent preconditions.
pub(super) struct ReconciledPromotionReceipt {
    /// The operation's immutable attempt: the joined receipt, or for a retired
    /// promotion whose receipt is lost (ADR-0379 decision 8) the attempt the
    /// control row embeds, which fixes the same request and selection.
    attempt: riffdb_storage_api::ReplicationPromotionReceiptV1,
    /// Whether the join was made with a present external receipt, whose
    /// continued presence is then required. A retired join without one
    /// matches and covers no receipt (ADR-0379 decision 8).
    joined_receipt: bool,
    restores: Vec<restored::RestoreReceipt>,
}

impl ReconciledPromotionReceipt {
    /// The join of a promotion whose lineage holds its exact retirement.
    pub(super) fn retired(
        attempt: riffdb_storage_api::ReplicationPromotionReceiptV1,
        joined_receipt: bool,
    ) -> Self {
        Self {
            attempt,
            joined_receipt,
            restores: Vec::new(),
        }
    }

    pub(super) fn matches(
        &self,
        receipt: &riffdb_storage_api::ReplicationPromotionReceiptV1,
    ) -> bool {
        self.joined_receipt && &self.attempt == receipt
    }

    /// Whether the join was made with a present receipt it keeps requiring.
    pub(super) const fn requires_receipt(&self) -> bool {
        self.joined_receipt
    }

    // Exact committed success resolves the operation without rewriting an older
    // invocation's audit. Before selection it could not have cut over; after
    // selection it must name the same immutable choice. A second invocation
    // claiming committed/validated authority is contradictory, never covered.
    pub(super) fn covers_pre_cutover_attempt(
        &self,
        receipt: &riffdb_storage_api::ReplicationPromotionReceiptV1,
    ) -> bool {
        matches!(
            receipt.phase(),
            Phase::Attempted
                | Phase::Draining
                | Phase::Offline
                | Phase::Selected
                | Phase::CutoverPending
        ) && receipt.request() == self.attempt.request()
            && receipt
                .selection()
                .is_none_or(|selection| self.attempt.selection() == Some(selection))
    }

    pub(super) fn verify_restores(
        &self,
        owner: &RedbMaintenanceStorage,
    ) -> Result<(), StorageError> {
        restored::verify_receipts(owner, &self.restores)
    }
}

/// What bounded discovery found for the current lineage's promotion.
#[derive(Clone, Eq, PartialEq)]
pub enum PromotionDiscoveryV1 {
    /// The current lineage was not created by a discoverable promotion, or the
    /// store is an attached follower.
    None,
    /// A committed promotion without its retirement: exact external
    /// reconciliation and a complete validation are still required.
    Unretired(Box<Record>),
    /// The promotion's lineage holds its exact single retirement (ADR-0379).
    Retired(Box<RetiredPromotionV1>),
}

/// A retired promotion: its control row and the retirement that matches it.
/// Evidence only; it grants no readiness and no source authority.
#[derive(Clone, Eq, PartialEq)]
pub struct RetiredPromotionV1 {
    pub(in crate::maintenance) control: Record,
    pub(in crate::maintenance) retirement:
        riffdb_storage_api::StoredPromotionRetirementAdministrationV1,
}

impl RetiredPromotionV1 {
    /// The retained promotion control row.
    #[must_use]
    pub const fn control(&self) -> &Record {
        &self.control
    }

    /// The retirement record that matches the control row exactly.
    #[must_use]
    pub const fn retirement(
        &self,
    ) -> &riffdb_storage_api::StoredPromotionRetirementAdministrationV1 {
        &self.retirement
    }
}

/// The external receipt found by a retired join (ADR-0379 decisions 8, 11).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetiredPromotionReceiptV1 {
    /// The exact `Succeeded` receipt is present and matched.
    Present,
    /// The receipt is absent: the store is ready and carries the standing
    /// `promotion_receipt_missing` finding until it is restored or
    /// acknowledged.
    Missing,
    /// The receipt is absent and a matching operator acknowledgement is
    /// present beside the ledger.
    Acknowledged,
}

/// A retired promotion joined with the external ledger.
#[derive(Clone, Eq, PartialEq)]
pub struct RetiredPromotionJoinV1 {
    promotion: RetiredPromotionV1,
    receipt: RetiredPromotionReceiptV1,
}

impl RetiredPromotionJoinV1 {
    /// The retired promotion's control row and retirement.
    #[must_use]
    pub const fn promotion(&self) -> &RetiredPromotionV1 {
        &self.promotion
    }

    /// The state of its external receipt.
    #[must_use]
    pub const fn receipt(&self) -> RetiredPromotionReceiptV1 {
        self.receipt
    }
}

/// What the lost-receipt acknowledgement found and did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementV1 {
    /// The acknowledgement was written by this call.
    Acknowledged,
    /// A matching acknowledgement was already present.
    AlreadyAcknowledged,
    /// The promotion's exact receipt is present: nothing is lost.
    ReceiptPresent,
    /// The current lineage holds no retired promotion.
    NoRetiredPromotion,
    /// A replay found no acknowledgement recorded for the held retired
    /// promotion. The replay writes nothing.
    NotRecorded,
}

/// Whether a running server's acknowledgement may write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementModeV1 {
    /// A new request: write the acknowledgement when the receipt is missing.
    Acknowledge,
    /// A replayed request, whose own outcome may already be durable: it
    /// reports whether the acknowledgement is recorded, taking no custody or
    /// join, and marks a recorded one on the finding.
    Replay,
}

/// Why a running server's acknowledgement has no result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementFailureV1 {
    /// Storage was temporarily unavailable before anything was renamed into
    /// place: nothing was acknowledged, and a retry may succeed.
    Unavailable,
    /// The receipt ledger as it stands cannot be joined to the retired
    /// promotion: it contradicts the retirement or fails custody. Nothing was
    /// written.
    LedgerConflict,
    /// The acknowledgement was renamed into place but its durability or
    /// custody could not be confirmed: it may be durable.
    OutcomeUnknown,
}

impl PromotionReceiptLossAcknowledgementFailureV1 {
    /// Classifies a re-join failure: a transient storage failure is
    /// retryable, and any other refusal is a ledger conflict.
    fn from_join(error: &StorageError) -> Self {
        if matches!(
            error.kind(),
            StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown
        ) {
            Self::Unavailable
        } else {
            Self::LedgerConflict
        }
    }
}

/// The standing promotion-receipt finding of one maintenance owner
/// (`ADR-0379` decision 11): the last retired ledger join it took, shared
/// read-only with the running server's health. Only a successful join, a
/// discovery of no retired promotion, or a replay that finds a matching
/// acknowledgement replaces it; a refused join leaves it.
/// Constant size: one join per owner.
#[derive(Clone, Default)]
pub struct PromotionReceiptFindingV1(Arc<std::sync::Mutex<Option<RetiredPromotionJoinV1>>>);

impl PromotionReceiptFindingV1 {
    /// The receipt state of the last retired join, or `None` when this owner
    /// holds no retired promotion. A poisoned cell reports `None` only after
    /// the owner that poisoned it has already failed its operation.
    #[must_use]
    pub fn receipt(&self) -> Option<RetiredPromotionReceiptV1> {
        self.current().map(|joined| joined.receipt)
    }

    fn current(&self) -> Option<RetiredPromotionJoinV1> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(in crate::maintenance) fn set_present(&self, promotion: RetiredPromotionV1) {
        self.set(Some(RetiredPromotionJoinV1 {
            promotion,
            receipt: RetiredPromotionReceiptV1::Present,
        }));
    }

    fn set(&self, joined: Option<RetiredPromotionJoinV1>) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = joined;
    }
}

impl std::fmt::Debug for PromotionReceiptFindingV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("PromotionReceiptFindingV1")
            .field(&self.receipt())
            .finish()
    }
}

/// Exact committed audit/control/anchor binding. Source recovery additionally
/// joins the external attempt under the exclusive ledger owner. A verified
/// private backup may use this binding for fenced validation only.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct PromotionValidationBinding {
    pub(super) record: Record,
}

impl PromotionValidationBinding {
    pub(crate) fn for_verified_backup(
        read: &redb::ReadTransaction,
        manifest: &OfflineBackupManifestV1,
    ) -> Result<Option<Self>, StorageError> {
        let Some(record) = crate::promotion_cutover::current_record(read)? else {
            return Ok(None);
        };
        let binding = Self { record };
        binding.validate(read)?;
        let lineage = binding
            .record
            .attempt()
            .selection()
            .ok_or_else(corrupt)?
            .published_lineage();
        if manifest.database_id() != lineage.database_id()
            || manifest.history_incarnation() != Some(lineage.history_incarnation())
        {
            return Err(corrupt());
        }
        Ok(Some(binding))
    }

    /// The committed promotion of a store held by the conversion host, bound
    /// from the store alone and validated against it. The host joins or
    /// accepts the absence of the external receipt separately (`ADR-0379`
    /// decisions 12 and 13); this binding only lets the held store be
    /// recovered and completely validated as the promoted source it is.
    pub(crate) fn for_conversion(
        read: &redb::ReadTransaction,
    ) -> Result<Option<Self>, StorageError> {
        let Some(record) = crate::promotion_cutover::current_record(read)? else {
            return Ok(None);
        };
        let binding = Self { record };
        binding.validate(read)?;
        Ok(Some(binding))
    }

    pub(crate) fn validate(&self, read: &redb::ReadTransaction) -> Result<(), StorageError> {
        let retained =
            crate::changelog_v3_roots::read_checkpoint_roots(read)?.ok_or_else(corrupt)?;
        let expected = self.history(read)?;
        if retained.lineage() != expected.lineage()
            || retained.anchor() != expected.anchor()
            || crate::follower_lifecycle::is_attached(read)?
        {
            return Err(corrupt());
        }
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        let admission = crate::primary_admission_roots::read(&meta)?.ok_or_else(corrupt)?;
        if admission.lineage() != retained.lineage() {
            return Err(corrupt());
        }
        let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
        // Catalog V2 writes promotion revision 1 and catalog V3 revision 2.
        let encoded = encode_promotion_administration(&self.record).map_err(codec_error)?;
        if audit
            .get(crate::keys::encode_audit_key(self.record.administration_sequence()).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?
            .value()
            != encoded.as_bytes()
        {
            return Err(corrupt());
        }
        validate_record(
            &self.record,
            retained,
            &audit,
            &read
                .open_table(crate::layout::AUDIT_BY_REQUEST)
                .map_err(table_error)?,
            &read
                .open_table(crate::changelog_v3_activation::HISTORY)
                .map_err(table_error)?,
        )
    }

    /// The initial history state of this promotion's anchor, reconstructed
    /// from the store's retained Audit rows (a catalog V3 promotion that mints
    /// an incarnation needs its inheritance fact).
    pub(crate) fn history(
        &self,
        read: &redb::ReadTransaction,
    ) -> Result<riffdb_storage_api::ChangelogHistoryStateV3, StorageError> {
        let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
        history_in(&self.record, &audit)
    }

    fn require_initial_cutover(&self, read: &redb::ReadTransaction) -> Result<(), StorageError> {
        self.validate(read)?;
        if crate::changelog_v3_roots::read_checkpoint_roots(read)? != Some(self.history(read)?) {
            return Err(corrupt());
        }
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        if crate::primary_admission_roots::read(&meta)?
            .ok_or_else(corrupt)?
            .fence()
            .is_some()
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

impl RedbMaintenanceStorage {
    /// Discovers an already committed current-lineage promotion under exclusive
    /// pinned custody and joins its exact external attempt. An attached follower
    /// returns None; this method never promotes, advances a receipt or grants
    /// readiness. Full reconciliation and ordinary server validation must follow.
    /// The caller must supply an existing database with the current format marker.
    pub fn discover_committed_promotion(&self) -> Result<Option<Record>, StorageError> {
        Ok(match self.discover_promotion()? {
            PromotionDiscoveryV1::Unretired(record) => Some(*record),
            PromotionDiscoveryV1::None | PromotionDiscoveryV1::Retired(_) => None,
        })
    }

    /// Joins a retired current-lineage promotion with the external ledger
    /// under this exclusive owner (ADR-0379 decision 8), with no validation
    /// walk: the store is then opened by the ordinary source open and ordinary
    /// start-up validation. A present receipt for that promotion must be the
    /// exact `Succeeded` receipt of its control row and retirement; an absent
    /// one is tolerated and reported as [`RetiredPromotionReceiptV1::Missing`];
    /// a contradictory receipt, another unresolved attempt or a temporary
    /// still fences. Returns `None` when the current lineage holds no retired
    /// promotion, and then keeps any join this owner already holds (a
    /// committed or restored promotion's reconciliation); a discovery failure
    /// revokes it.
    pub fn join_retired_promotion(
        &mut self,
    ) -> Result<Option<RetiredPromotionJoinV1>, StorageError> {
        match self.discover_promotion() {
            Ok(PromotionDiscoveryV1::Retired(retired)) => self.join_retired(*retired).map(Some),
            Ok(PromotionDiscoveryV1::None | PromotionDiscoveryV1::Unretired(_)) => Ok(None),
            Err(error) => {
                self.reconciled_promotion = None;
                Err(error)
            }
        }
    }

    /// Joins a retired promotion that [`Self::discover_promotion`] returned
    /// under this owner, so a caller that already discovered it does not open
    /// the inspection engine again. A successful join replaces this owner's
    /// join and its standing finding. A refusal never touches the finding,
    /// so a failed runtime re-join cannot erase it and a retry can still
    /// acknowledge. A transient failure also keeps the earlier join, so the
    /// maintenance it admitted continues; a definite refusal (a ledger that
    /// contradicts the retirement or fails custody) revokes the join, so
    /// maintenance stays fenced until a join succeeds again.
    pub fn join_retired(
        &mut self,
        retired: RetiredPromotionV1,
    ) -> Result<RetiredPromotionJoinV1, StorageError> {
        let previous = self.reconciled_promotion.take();
        match self.join_retired_ledger(retired) {
            Ok(joined) => {
                self.promotion_receipt_finding.set(Some(joined.clone()));
                Ok(joined)
            }
            Err(error) => {
                if matches!(
                    error.kind(),
                    StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown
                ) {
                    self.reconciled_promotion = previous;
                }
                Err(error)
            }
        }
    }

    /// The standing promotion-receipt finding of this owner, shared with the
    /// running server's health (`ADR-0379` decision 11).
    #[must_use]
    pub fn promotion_receipt_finding(&self) -> PromotionReceiptFindingV1 {
        self.promotion_receipt_finding.clone()
    }

    fn join_retired_ledger(
        &mut self,
        retired: RetiredPromotionV1,
    ) -> Result<RetiredPromotionJoinV1, StorageError> {
        self.reconciled_promotion = None;
        self.hit(RedbMaintenanceFailpoint::BeforeRetiredLedgerJoin, false)?;
        let control = &retired.control;
        let inventory = self.promotion_receipts()?;
        let present = inventory
            .receipts()
            .iter()
            .find(|receipt| receipt.request_id() == control.attempt().request_id())
            .cloned();
        let joined_receipt = match &present {
            Some(receipt) => {
                if receipt.phase() != Phase::Succeeded
                    || !receipt.monotonically_extends(control.attempt())
                    || receipt.timestamp() != retired.retirement.timestamp()
                    || receipt.request().operation_id() != retired.retirement.operation_id()
                {
                    return Err(corrupt());
                }
                true
            }
            None => false,
        };
        self.reconciled_promotion = Some(ReconciledPromotionReceipt::retired(
            present.unwrap_or_else(|| control.attempt().clone()),
            joined_receipt,
        ));
        if let Err(error) = self.require_no_unreconciled_promotion() {
            self.reconciled_promotion = None;
            return Err(error);
        }
        let receipt = if joined_receipt {
            RetiredPromotionReceiptV1::Present
        } else {
            match self.receipt_loss_acknowledged(&retired.retirement) {
                Ok(true) => RetiredPromotionReceiptV1::Acknowledged,
                Ok(false) => RetiredPromotionReceiptV1::Missing,
                Err(error) => {
                    self.reconciled_promotion = None;
                    return Err(error);
                }
            }
        };
        Ok(RetiredPromotionJoinV1 {
            promotion: retired,
            receipt,
        })
    }

    /// The audited operator acknowledgement of a lost promotion receipt
    /// (`ADR-0379` decision 11). It takes the retired ledger join first, so it
    /// can never lift a fence: a contradictory receipt, another unresolved
    /// attempt or an unretired promotion refuses exactly as a start does. It
    /// writes the bounded external acknowledgement only for a retired promotion
    /// whose receipt is absent; a present receipt needs none.
    pub fn acknowledge_promotion_receipt_loss(
        &mut self,
    ) -> Result<PromotionReceiptLossAcknowledgementV1, StorageError> {
        let Some(joined) = self.join_retired_promotion()? else {
            return Ok(PromotionReceiptLossAcknowledgementV1::NoRetiredPromotion);
        };
        self.acknowledge_joined(joined)
    }

    /// The same acknowledgement on a running server, whose store is open and
    /// so is never inspected again: it binds the retired promotion this owner
    /// last joined and re-takes that ledger join as the ledger now stands. A
    /// receipt ledger restored since start is taken into custody when it is
    /// owner-only, so an exact restored receipt reports
    /// [`PromotionReceiptLossAcknowledgementV1::ReceiptPresent`]. A
    /// contradictory receipt, another unresolved attempt, a temporary or an
    /// unsafe ledger refuses with
    /// [`PromotionReceiptLossAcknowledgementFailureV1::LedgerConflict`],
    /// nothing written and this owner's finding and ledger custody unchanged;
    /// the next start applies the contradictory-receipt rule. With no retired
    /// join held it reports
    /// [`PromotionReceiptLossAcknowledgementV1::NoRetiredPromotion`]. A
    /// [`PromotionReceiptLossAcknowledgementModeV1::Replay`] takes no custody,
    /// no join and no revocation: it only reads whether an acknowledgement
    /// for the held retired promotion is recorded, reporting
    /// [`PromotionReceiptLossAcknowledgementV1::Acknowledged`] (and marking
    /// the finding acknowledged, as ADR-0379 decision 11 requires while a
    /// matching acknowledgement is present) or
    /// [`PromotionReceiptLossAcknowledgementV1::NotRecorded`].
    pub fn acknowledge_joined_promotion_receipt_loss(
        &mut self,
        mode: PromotionReceiptLossAcknowledgementModeV1,
    ) -> Result<PromotionReceiptLossAcknowledgementV1, PromotionReceiptLossAcknowledgementFailureV1>
    {
        if mode == PromotionReceiptLossAcknowledgementModeV1::Replay {
            return self.replayed_promotion_receipt_loss();
        }
        let Some(held) = self.promotion_receipt_finding.current() else {
            return Ok(PromotionReceiptLossAcknowledgementV1::NoRetiredPromotion);
        };
        let adopted = self
            .adopt_restored_promotion_directory()
            .map_err(|error| PromotionReceiptLossAcknowledgementFailureV1::from_join(&error))?;
        let joined = match self.join_retired(held.promotion) {
            Ok(joined) => joined,
            Err(error) => {
                if adopted {
                    self.release_adopted_promotion_directory();
                }
                return Err(PromotionReceiptLossAcknowledgementFailureV1::from_join(
                    &error,
                ));
            }
        };
        match joined.receipt {
            RetiredPromotionReceiptV1::Present => {
                Ok(PromotionReceiptLossAcknowledgementV1::ReceiptPresent)
            }
            RetiredPromotionReceiptV1::Acknowledged => {
                Ok(PromotionReceiptLossAcknowledgementV1::AlreadyAcknowledged)
            }
            RetiredPromotionReceiptV1::Missing => {
                self.write_classified_receipt_loss_acknowledgement(joined.promotion.retirement())
                    .map_err(|failure| match failure {
                        AcknowledgementWriteFailure::NotWritten(_) => {
                            PromotionReceiptLossAcknowledgementFailureV1::Unavailable
                        }
                        AcknowledgementWriteFailure::Uncertain(_) => {
                            PromotionReceiptLossAcknowledgementFailureV1::OutcomeUnknown
                        }
                    })?;
                self.promotion_receipt_finding
                    .set(Some(RetiredPromotionJoinV1 {
                        promotion: joined.promotion,
                        receipt: RetiredPromotionReceiptV1::Acknowledged,
                    }));
                Ok(PromotionReceiptLossAcknowledgementV1::Acknowledged)
            }
        }
    }

    /// The replay: whether the acknowledgement beside the ledger binds the
    /// retired promotion this owner holds. It changes no custody or join; a
    /// matching record marks the finding acknowledged, its only effect.
    fn replayed_promotion_receipt_loss(
        &mut self,
    ) -> Result<PromotionReceiptLossAcknowledgementV1, PromotionReceiptLossAcknowledgementFailureV1>
    {
        let Some(held) = self.promotion_receipt_finding.current() else {
            return Ok(PromotionReceiptLossAcknowledgementV1::NotRecorded);
        };
        match self.receipt_loss_acknowledged(held.promotion.retirement()) {
            Ok(true) => {
                self.promotion_receipt_finding
                    .set(Some(RetiredPromotionJoinV1 {
                        promotion: held.promotion,
                        receipt: RetiredPromotionReceiptV1::Acknowledged,
                    }));
                Ok(PromotionReceiptLossAcknowledgementV1::Acknowledged)
            }
            Ok(false) => Ok(PromotionReceiptLossAcknowledgementV1::NotRecorded),
            Err(error) => Err(PromotionReceiptLossAcknowledgementFailureV1::from_join(
                &error,
            )),
        }
    }

    fn acknowledge_joined(
        &mut self,
        joined: RetiredPromotionJoinV1,
    ) -> Result<PromotionReceiptLossAcknowledgementV1, StorageError> {
        Ok(match joined.receipt {
            RetiredPromotionReceiptV1::Present => {
                PromotionReceiptLossAcknowledgementV1::ReceiptPresent
            }
            RetiredPromotionReceiptV1::Acknowledged => {
                PromotionReceiptLossAcknowledgementV1::AlreadyAcknowledged
            }
            RetiredPromotionReceiptV1::Missing => {
                self.write_receipt_loss_acknowledgement(joined.promotion.retirement())?;
                self.promotion_receipt_finding
                    .set(Some(RetiredPromotionJoinV1 {
                        promotion: joined.promotion,
                        receipt: RetiredPromotionReceiptV1::Acknowledged,
                    }));
                PromotionReceiptLossAcknowledgementV1::Acknowledged
            }
        })
    }

    /// Opens the store of a retired promotion through the ordinary source open
    /// on this owner's pinned file, after [`Self::join_retired_promotion`] took
    /// its ledger join. No promotion validation walk runs (`ADR-0379`).
    pub fn open_retired_promotion_source(
        &self,
        profile: crate::RedbCommitProfile,
        publication: Arc<dyn ChangelogPublicationPort>,
    ) -> Result<crate::RedbStore, StorageError> {
        if self
            .reconciled_promotion
            .as_ref()
            .is_none_or(|joined| !joined.restores.is_empty())
        {
            return Err(invariant());
        }
        self.require_no_unreconciled_promotion()?;
        let (file, marker) = self.open_promotion_files()?;
        let store = crate::RedbStore::open_restored_source(
            &self.database_file,
            &file,
            profile,
            publication,
        )?;
        self.verify_promotion_files(&file, &marker)?;
        Ok(store)
    }

    /// Bounded discovery of the current lineage's promotion: none, unretired
    /// (the exact binding is validated and its external attempt matched), or
    /// retired by its exact single retirement record (ADR-0379 decision 8).
    /// An attached follower reports `None`. Grants no readiness.
    pub fn discover_promotion(&self) -> Result<PromotionDiscoveryV1, StorageError> {
        let publication =
            super::native_publication::IntentInventory::read(&self.receipts_directory_guard)?;
        if publication.current.is_some() || publication.temporary_name().is_some() {
            // An inspection open can change redb even without an application
            // transaction. Native restore must consume its intent before any
            // such engine open; defer this optional probe to its owned startup.
            // No pending or unmatched promotion receipt may be hidden: verify
            // the ordinary promotion fence and whole closed receipt inventory.
            self.verify_path_ownership()?;
            self.read_complete_inventory_mode(true, false)?;
            return Ok(PromotionDiscoveryV1::None);
        }
        let preflight = crate::format_preflight::preflight_durable_format_path(&self.database_file)
            .map_err(|_| storage_error(StorageErrorKind::IncompatibleFormat))?;
        if !matches!(
            preflight,
            crate::RedbDurableFormatPreflight::OpenCurrent
                | crate::RedbDurableFormatPreflight::OnlineCompatibleAdvance { .. }
        ) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let (file, marker) = self.open_admissible_promotion_files()?;
        let found = {
            let database = InspectionEngine::open(&file)?;
            self.verify_admissible_promotion_files(&file, &marker)?;
            let read = database.begin_read()?;
            let _resolver =
                crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
            if crate::follower_lifecycle::is_attached(&read)? {
                PromotionDiscoveryV1::None
            } else {
                match crate::promotion_cutover::current_promotion(&read)? {
                    crate::promotion_cutover::CurrentPromotion::None => PromotionDiscoveryV1::None,
                    crate::promotion_cutover::CurrentPromotion::Unretired(record) => {
                        PromotionValidationBinding {
                            record: record.clone(),
                        }
                        .validate(&read)?;
                        self.matching_promotion_attempt(&record)?;
                        PromotionDiscoveryV1::Unretired(Box::new(record))
                    }
                    // The ordinary source open and start-up validation prove
                    // a retired store; its ledger join is separate.
                    crate::promotion_cutover::CurrentPromotion::Retired(control, retirement) => {
                        PromotionDiscoveryV1::Retired(Box::new(RetiredPromotionV1 {
                            control,
                            retirement,
                        }))
                    }
                }
            }
        };
        self.verify_admissible_promotion_files(&file, &marker)?;
        if !matches!(found, PromotionDiscoveryV1::Retired(_)) {
            self.promotion_receipt_finding.set(None);
        }
        Ok(found)
    }

    fn matching_promotion_attempt(
        &self,
        record: &Record,
    ) -> Result<riffdb_storage_api::ReplicationPromotionReceiptV1, StorageError> {
        let inventory = self.promotion_receipts()?;
        let attempt = inventory
            .receipts()
            .iter()
            .find(|attempt| attempt.request_id() == record.attempt().request_id())
            .filter(|attempt| attempt.monotonically_extends(record.attempt()))
            .cloned()
            .ok_or_else(corrupt)?;
        if !matches!(
            attempt.phase(),
            Phase::CutoverPending | Phase::CutoverCommitted | Phase::Validated | Phase::Succeeded
        ) || inventory.receipts().iter().any(|other| {
            !other.is_terminal()
                && other.request().operation_id() != attempt.request().operation_id()
        }) {
            return Err(corrupt());
        }
        Ok(attempt)
    }

    pub(super) fn open_promotion_files(&self) -> Result<(File, File), StorageError> {
        self.verify_path_custody()?;
        if let Ok(preflight @ crate::RedbDurableFormatPreflight::OnlineCompatibleAdvance { .. }) =
            crate::format_preflight::preflight_durable_format_path(&self.database_file)
        {
            crate::format_preflight::advance_compatible_current_marker(
                &self.database_file,
                preflight,
            )
            .map_err(|_| storage_error(StorageErrorKind::IncompatibleFormat))?;
        }
        let name = self.database_file.file_name().ok_or_else(invariant)?;
        let file = self
            .database_parent_guard
            .open_file_read_write(name)?
            .into_std();
        let marker_path = crate::durable_format_marker_path(&self.database_file);
        let marker_name = marker_path.file_name().ok_or_else(invariant)?;
        let mut marker = self
            .database_parent_guard
            .open_file(marker_name)?
            .into_std();
        crate::maintenance::path_guard::check_current_marker(&mut marker)?;
        self.verify_promotion_files(&file, &marker)?;
        Ok((file, marker))
    }

    pub(super) fn open_admissible_promotion_files(&self) -> Result<(File, File), StorageError> {
        self.verify_path_custody()?;
        let name = self.database_file.file_name().ok_or_else(invariant)?;
        let file = self
            .database_parent_guard
            .open_file_read_write(name)?
            .into_std();
        let marker_path = crate::durable_format_marker_path(&self.database_file);
        let marker_name = marker_path.file_name().ok_or_else(invariant)?;
        let mut marker = self
            .database_parent_guard
            .open_file(marker_name)?
            .into_std();
        crate::maintenance::path_guard::check_admissible_marker(&mut marker)?;
        self.verify_admissible_promotion_files(&file, &marker)?;
        Ok((file, marker))
    }

    /// Reconciles only an already committed promotion. Before cutover, this
    /// refuses without advancing the receipt or granting any source handle.
    /// Pending recovery proves the whole ordinary source while privately fenced,
    /// then durably publishes the remaining external phases. A succeeded retry
    /// checks the original authority and preserves subsequent source history.
    ///
    /// On catalog V3 the retirement is the last step of promotion (`ADR-0379`
    /// decision 4): an unretired promotion is always validated completely in
    /// this process, even when its receipt already reads `Succeeded`, then
    /// retired while its roots are still exactly the initial cutover state,
    /// and the store is opened through the retired promotion's ordinary
    /// source open. A crash between the `Succeeded` receipt and the retirement
    /// therefore revalidates and retires on the next start.
    ///
    /// The returned store remains dormant: server composition must complete its
    /// normal catalog/structural proof join before acquiring operational ports.
    pub fn reconcile_committed_promotion(
        &mut self,
        record: &Record,
        inputs: StartupValidationInputs,
        cancellation: Arc<AtomicBool>,
        profile: crate::RedbCommitProfile,
        publication: Arc<dyn ChangelogPublicationPort>,
    ) -> Result<crate::RedbStore, StorageError> {
        // A failed fresh validation must not leave an earlier maintenance join
        // available. The complete current ledger is still checked on every use.
        self.reconciled_promotion = None;
        cancelled(&cancellation)?;
        self.verify_path_custody()?;
        let mut attempt = self.matching_promotion_attempt(record)?;
        let binding = Arc::new(PromotionValidationBinding {
            record: record.clone(),
        });
        let retires = record
            .attempt()
            .selection()
            .ok_or_else(corrupt)?
            .published_lineage()
            .catalog_digest()
            == riffdb_storage_api::AuthoritativeStateCatalogV3.digest();
        let validates = retires || attempt.phase() != Phase::Succeeded;
        // A retry over a catalog V3 promotion that already holds its exact
        // retirement takes the retired join and the ordinary source open, as
        // every later start does; it never validates or retires again.
        if retires && let PromotionDiscoveryV1::Retired(retired) = self.discover_promotion()? {
            if retired.control() != record {
                return Err(corrupt());
            }
            let joined = self.join_retired(*retired)?;
            if joined.receipt != RetiredPromotionReceiptV1::Present {
                self.reconciled_promotion = None;
                return Err(corrupt());
            }
            return self.open_retired_promotion_source(profile, publication);
        }
        // Every refusal of the authority join is decided on the store as found,
        // before the marker advance or any receipt write, so a refused start
        // leaves the store and its siblings exactly as they were.
        {
            let (file, marker) = self.open_admissible_promotion_files()?;
            {
                let database = InspectionEngine::open(&file)?;
                self.verify_admissible_promotion_files(&file, &marker)?;
                let read = database.begin_read()?;
                let _resolver = crate::history_stub::HistoryResolver::register_beside(
                    &self.database_file,
                    &read,
                );
                binding.validate(&read)?;
                if validates {
                    binding.require_initial_cutover(&read)?;
                    for path in [
                        crate::journal::journal_path(&self.database_file),
                        crate::journal::checkpoint_journal_path(&self.database_file),
                        crate::journal::spare_journal_path(&self.database_file),
                    ] {
                        if path.try_exists().map_err(io_unavailable)? {
                            return Err(corrupt());
                        }
                    }
                }
            }
            self.verify_admissible_promotion_files(&file, &marker)?;
        }
        let (file, marker) = self.open_promotion_files()?;
        self.verify_promotion_files(&file, &marker)?;
        edge("authority-joined");
        if attempt.phase() == Phase::CutoverPending {
            attempt
                .advance(Step::Phase(Phase::CutoverCommitted))
                .map_err(value_error)?;
            self.persist_promotion_receipt(&attempt)?;
        }
        edge("committed-receipt");
        if validates {
            // A decoded Validated phase is never substituted for a new complete
            // walk after interruption. No journal or local writer exists here.
            crate::startup::validate_committed_promotion(
                &self.database_file,
                &file,
                Arc::clone(&binding),
                inputs.clone(),
                Arc::clone(&cancellation),
            )?;
            self.verify_promotion_files(&file, &marker)?;
            edge("source-validated");
            cancelled(&cancellation)?;
            if attempt.phase() == Phase::CutoverCommitted {
                attempt
                    .advance(Step::Phase(Phase::Validated))
                    .map_err(value_error)?;
                self.persist_promotion_receipt(&attempt)?;
            }
            edge("validated-receipt");
            if attempt.phase() != Phase::Succeeded {
                attempt
                    .advance(Step::Phase(Phase::Succeeded))
                    .map_err(value_error)?;
            }
        }
        // Re-establish file and parent durability for an uncertain identical
        // publication too, before constructing a source-capable store.
        self.persist_promotion_receipt(&attempt)?;
        self.verify_promotion_files(&file, &marker)?;
        edge("succeeded-receipt");
        cancelled(&cancellation)?;
        if retires {
            // The complete source validation above passed in this process,
            // under this exclusive owner, on the initial cutover roots.
            self.retire_validated_promotion(super::ValidatedPromotionSourceV1 {
                record: record.clone(),
            })?;
            self.verify_promotion_files(&file, &marker)?;
            edge("retired");
            drop((file, marker));
            let joined = self.join_retired_promotion()?.ok_or_else(corrupt)?;
            if joined.promotion.control() != record
                || joined.receipt != RetiredPromotionReceiptV1::Present
            {
                self.reconciled_promotion = None;
                return Err(corrupt());
            }
            let store = self.open_retired_promotion_source(profile, publication)?;
            edge("source-opened");
            return Ok(store);
        }
        let store = crate::RedbStore::open_reconciled_promotion(
            &self.database_file,
            &file,
            binding,
            profile,
            publication,
        )?;
        edge("source-open-begun");
        let store = crate::startup::validate_reconciled_promotion(store, inputs, cancellation)?;
        self.verify_promotion_files(&file, &marker)?;
        edge("source-opened");
        self.reconciled_promotion = Some(ReconciledPromotionReceipt {
            attempt,
            joined_receipt: true,
            restores: Vec::new(),
        });
        Ok(store)
    }

    pub(super) fn verify_promotion_files(
        &self,
        file: &File,
        marker: &File,
    ) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        crate::maintenance::path_guard::check_current_marker(
            &mut marker.try_clone().map_err(io_unavailable)?,
        )?;
        let marker_path = crate::durable_format_marker_path(&self.database_file);
        if !self
            .database_parent_guard
            .regular_file_matches(self.database_file.file_name().ok_or_else(invariant)?, file)?
            || !self
                .database_parent_guard
                .regular_file_matches(marker_path.file_name().ok_or_else(invariant)?, marker)?
        {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(super) fn verify_admissible_promotion_files(
        &self,
        file: &File,
        marker: &File,
    ) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        crate::maintenance::path_guard::check_admissible_marker(
            &mut marker.try_clone().map_err(io_unavailable)?,
        )?;
        let marker_path = crate::durable_format_marker_path(&self.database_file);
        if !self
            .database_parent_guard
            .regular_file_matches(self.database_file.file_name().ok_or_else(invariant)?, file)?
            || !self
                .database_parent_guard
                .regular_file_matches(marker_path.file_name().ok_or_else(invariant)?, marker)?
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

fn cancelled(cancellation: &AtomicBool) -> Result<(), StorageError> {
    if cancellation.load(Ordering::Acquire) {
        Err(storage_error(StorageErrorKind::Unavailable))
    } else {
        Ok(())
    }
}

fn edge(_name: &str) {
    // Process cuts for real-daemon tests too (ADR-0379 decision 10, PRT-002).
    #[cfg(any(test, feature = "test-fixtures"))]
    if std::env::var("RIFFDB_PROMOTION_RECONCILIATION_CRASH_EDGE")
        .ok()
        .as_deref()
        == Some(_name)
    {
        crate::hooks::abort_without_core_dump();
    }
}
