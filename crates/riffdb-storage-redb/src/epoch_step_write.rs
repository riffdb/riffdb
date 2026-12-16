//! The one epoch step a continued designation writes (`ADR-0403` decision 3).
//!
//! The step is a closed recipe: one Audit put of the step record at the next
//! administration sequence and the administration allocator update, under
//! attribution `EpochStep` (37), succeeding exactly the designation's anchor.
//! In the same engine transaction the store's lineage epoch moves to the
//! designated epoch everywhere it is recorded: the `leadership_epoch/v1` meta
//! key, the history-state lineage and the Active admission lineage (decision
//! 1). No caller supplies a mutation.
use super::*;
use crate::changelog_v3_write::{apply_mutation, check_predecessor};
use crate::error::{codec_error, precommit_storage_error, table_error};
use crate::layout::META;
use riffdb_storage_api::{
    AdministrationSequenceAllocator, AuthoritativeMutationV3, AuthoritativeNamespaceV2,
    EpochStepOutcomeV1 as Outcome, EpochStepRefusalV1 as Refusal, EpochStepRequestV1,
    ReplicationPrimaryAdmissionV1, StoredEpochStepAdministrationV1 as Step,
    proto_codec::{
        decode_epoch_step_administration_v1, decode_replication_follower_state_v3,
        encode_administration_sequence_allocator_v1, encode_changelog_history_state_v3,
        encode_changelog_transaction_allocator_v3, encode_epoch_step_administration_v1,
        encode_leadership_epoch_v1, encode_replication_primary_admission,
    },
};
use riffdb_types::DualFrontier;

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn meta_key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

/// The step record's one canonical receipt: the only receipt any writer
/// commits under the closed `EpochStep` attribution.
pub(crate) fn canonical_receipt(step: &Step) -> Result<AuthoritativeTransactionV3, StorageError> {
    let predecessor = step.predecessor();
    let allocator = AdministrationSequenceAllocator::next(step.administration_sequence());
    let allocated = allocator.allocate_one().map_err(|_| corrupt())?;
    let encoded = encode_epoch_step_administration_v1(step).map_err(codec_error)?;
    let before = encode_administration_sequence_allocator_v1(allocator).map_err(codec_error)?;
    let after =
        encode_administration_sequence_allocator_v1(allocated.next()).map_err(codec_error)?;
    let mut mutations = vec![
        AuthoritativeMutationV3::put(
            N::Audit,
            &crate::keys::encode_audit_key(step.administration_sequence()),
            None,
            encoded.as_bytes(),
        )
        .map_err(|_| corrupt())?,
        AuthoritativeMutationV3::replace(
            N::NextAdministrationSequence,
            crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
            before.as_bytes(),
            after.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    ];
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: step.database_id(),
            history_incarnation: step.history_incarnation(),
            predecessor: Some(predecessor.sequence()),
            sequence: predecessor.sequence().checked_next().ok_or_else(corrupt)?,
            predecessor_frontier: predecessor.frontier(),
            covered_frontier: DualFrontier::new(
                predecessor.frontier().application(),
                Some(step.administration_sequence()),
            ),
            prior_history_hash: predecessor.history_hash(),
        },
        Source::EpochStep,
        mutations,
        riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
    )
    .map_err(|_| corrupt())
}

/// The step record a retained `EpochStep` receipt carries in its one Audit
/// put, checked to be exactly that record's canonical receipt.
pub(crate) fn step_of_receipt(receipt: &AuthoritativeTransactionV3) -> Result<Step, StorageError> {
    if receipt.attribution() != Source::EpochStep {
        return Err(corrupt());
    }
    let mut records = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace().as_v1() == Some(N::Audit));
    let (Some(record), None) = (records.next(), records.next()) else {
        return Err(corrupt());
    };
    let step = *decode_epoch_step_administration_v1(record.value().ok_or_else(corrupt)?)
        .map_err(codec_error)?
        .value();
    if canonical_receipt(&step)?.encode().map_err(|_| corrupt())?
        != receipt.encode().map_err(|_| corrupt())?
    {
        return Err(corrupt());
    }
    Ok(step)
}

/// The epoch steps of one retained walk (`ADR-0403` decision 9): the chain
/// starts at the history's minimum-resume epoch, each step keeps the database
/// and incarnation and leaves the epoch the previous one reached, and the
/// chain reaches the store's lineage epoch. Constant state.
#[derive(Default)]
pub(crate) struct RetainedEpochSteps(Option<riffdb_types::LeadershipEpochV1>);

impl RetainedEpochSteps {
    pub(crate) fn observe(
        &mut self,
        receipt: &AuthoritativeTransactionV3,
        history: History,
    ) -> Result<(), StorageError> {
        let step = step_of_receipt(receipt)?;
        let lineage = history.lineage();
        if step.database_id() != lineage.database_id()
            || step.history_incarnation() != lineage.history_incarnation()
            || lineage.catalog_digest() != riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
            || step.to_epoch() > lineage.leadership_epoch()
        {
            return Err(corrupt());
        }
        // The chain starts at the epoch in force at the minimum resume. The
        // minimum resume's own receipt is already in force there: a step at
        // it must reach that epoch; every later one must leave the epoch the
        // previous one reached.
        let reached = self.0.unwrap_or(history.minimum_resume_epoch());
        let chained = if receipt.binding().sequence == history.minimum_resume().sequence() {
            step.to_epoch() == reached
        } else {
            step.from_epoch() == reached
        };
        if !chained {
            return Err(corrupt());
        }
        self.0 = Some(step.to_epoch());
        Ok(())
    }

    /// The chain reaches the lineage epoch: a lineage raised without a
    /// retained step is refused (ADR-0403 decision 9).
    pub(crate) fn finish(&self, history: History) -> Result<(), StorageError> {
        if self.0.unwrap_or(history.minimum_resume_epoch()) != history.lineage().leadership_epoch()
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// The boundary epoch in force at a reclamation's new minimum resume
/// (ADR-0403 decision 9): the old minimum resume's, advanced by every epoch
/// step among the receipts after it up to and including the new floor's.
/// Constant state; the caller passes each receipt it reads, in order.
pub(crate) struct ReclaimedEpoch {
    after: riffdb_storage_api::ChangelogTransactionSequence,
    epoch: riffdb_types::LeadershipEpochV1,
}

impl ReclaimedEpoch {
    pub(crate) fn new(history: History) -> Self {
        Self {
            after: history.minimum_resume().sequence(),
            epoch: history.minimum_resume_epoch(),
        }
    }

    /// Applies `receipt` if it is a step after the old minimum resume; the
    /// old minimum resume's own receipt is already in its epoch.
    pub(crate) fn observe(
        &mut self,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<(), StorageError> {
        if receipt.binding().sequence <= self.after || receipt.attribution() != Source::EpochStep {
            return Ok(());
        }
        let step = step_of_receipt(receipt)?;
        if step.from_epoch() != self.epoch {
            return Err(corrupt());
        }
        self.epoch = step.to_epoch();
        self.after = receipt.binding().sequence;
        Ok(())
    }

    /// The epoch at the new floor, once `floor_receipt` (the receipt at the
    /// floor itself, which reclamation keeps) is observed.
    pub(crate) fn at_floor(
        mut self,
        floor_receipt: &AuthoritativeTransactionV3,
    ) -> Result<riffdb_types::LeadershipEpochV1, StorageError> {
        self.observe(floor_receipt)?;
        Ok(self.epoch)
    }
}

enum Staged {
    Write(Step),
    Done(Outcome),
}

impl RedbOperationalPorts {
    /// Writes, finds or refuses one epoch step under the drained writer
    /// barrier (`ADR-0403` decisions 3 and 5). A refusal writes nothing.
    pub(crate) fn step_epoch(&self, request: EpochStepRequestV1) -> Result<Outcome, StorageError> {
        if self.shared.is_follower_mode() {
            return Ok(Outcome::Refused(Refusal::AttachedFollower));
        }
        let write = Barrier::acquire(Arc::clone(&self.shared))?.begin()?;
        match stage(write.transaction()?, request)? {
            Staged::Done(outcome) => Ok(outcome),
            Staged::Write(step) => {
                write.validate()?;
                let encoded_leadership =
                    encode_leadership_epoch_v1(step.to_epoch()).map_err(codec_error)?;
                write.commit_epoch_step(step.to_epoch(), encoded_leadership.as_bytes())?;
                Ok(Outcome::Stepped(step))
            }
        }
    }
}

impl riffdb_storage_api::EpochStepPort for RedbOperationalPorts {
    fn step_epoch(&self, request: EpochStepRequestV1) -> Result<Outcome, StorageError> {
        Self::step_epoch(self, request)
    }
}

/// The `Active` row at a `Continue` step's successor lineage. The same
/// primary keeps its outstanding accepted-loss permissions across its own
/// restart, each re-stamped to the new epoch (ADR-0410 Amendment 12 item 1),
/// including those its own hand-off closed, which the `handed_off` row
/// records (ADR-0387 Amendment 7 item 2): no other node was designated.
fn continued_admission(
    successor: riffdb_storage_api::ChangelogLineageV3,
    carried: &[riffdb_storage_api::AcceptedLossPermissionV1],
) -> Result<ReplicationPrimaryAdmissionV1, StorageError> {
    let epoch = successor.leadership_epoch();
    let entries = carried
        .iter()
        .map(|entry| {
            riffdb_storage_api::AcceptedLossPermissionV1::new(
                entry.node_id(),
                entry.predecessor_incarnation(),
                epoch,
            )
        })
        .collect();
    ReplicationPrimaryAdmissionV1::active_with_permissions(successor, entries)
        .map_err(|_| corrupt())
}

fn stage(
    transaction: &redb::WriteTransaction,
    request: EpochStepRequestV1,
) -> Result<Staged, StorageError> {
    let refused = |refusal| Ok(Staged::Done(Outcome::Refused(refusal)));
    let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(transaction)?
        .ok_or_else(corrupt)?;
    let lineage = history.lineage();
    if lineage.catalog_digest() != riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        return refused(Refusal::NotCatalogV3);
    }
    let carried;
    {
        let meta = transaction.open_table(META).map_err(table_error)?;
        let follower = meta
            .get(meta_key(N::ReplicationFollowerState)?)
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        if decode_replication_follower_state_v3(follower.value())
            .map_err(codec_error)?
            .value()
            .attached_state()
            .is_some()
        {
            return refused(Refusal::AttachedFollower);
        }
        drop(follower);
        carried = match crate::primary_admission_roots::read(&meta)? {
            Some(admission) if admission.fence().is_none() && admission.lineage() == lineage => {
                admission.recorded_accepted_loss_permissions().to_vec()
            }
            Some(admission) if admission.fence().is_some() => return refused(Refusal::Fenced),
            _ => return Err(corrupt()),
        };
    }
    if lineage.history_incarnation() != request.history_incarnation {
        return refused(Refusal::IncarnationMismatch);
    }
    if lineage.leadership_epoch() >= request.to_epoch {
        // Restart (decision 5): the lineage is the designated epoch with the
        // step from this anchor retained, so there is nothing to do.
        return Ok(Staged::Done(
            retained_step(transaction, history, request)?.map_or(
                Outcome::Refused(Refusal::EpochNotBelow),
                Outcome::AlreadyStepped,
            ),
        ));
    }
    let tail = history.tail();
    if tail.sequence() != request.anchor_sequence || tail.history_hash() != request.anchor_hash {
        return refused(Refusal::TailNotAnchor);
    }
    let step = Step::at_anchor(lineage, tail, request.to_epoch, request.designation_digest)
        .map_err(|_| corrupt())?;
    let receipt = canonical_receipt(&step)?;
    let successor = history
        .advance_epoch_step(&receipt, &step)
        .map_err(|_| corrupt())?;
    let sequence_key = receipt.binding().sequence.get().to_be_bytes();
    if transaction
        .open_table(HISTORY)
        .map_err(table_error)?
        .get(sequence_key.as_slice())
        .map_err(precommit_storage_error)?
        .is_some()
    {
        return Err(corrupt());
    }
    for mutation in receipt.mutations() {
        check_predecessor(transaction, mutation)?;
    }
    // Finish every bounded encoding before the first mutation.
    let encoded_receipt = receipt.encode().map_err(|_| corrupt())?;
    let roots = [
        (
            meta_key(N::ChangelogHistoryState)?,
            encode_changelog_history_state_v3(successor).map_err(codec_error)?,
        ),
        (
            meta_key(N::NextChangelogTransaction)?,
            encode_changelog_transaction_allocator_v3(successor.expected_allocator())
                .map_err(codec_error)?,
        ),
        (
            meta_key(N::LeadershipEpoch)?,
            encode_leadership_epoch_v1(request.to_epoch).map_err(codec_error)?,
        ),
        (
            AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
                .metadata_key()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
            encode_replication_primary_admission(&continued_admission(
                successor.lineage(),
                &carried,
            )?)
            .map_err(codec_error)?,
        ),
    ];
    for mutation in receipt.mutations() {
        apply_mutation(transaction, mutation)?;
    }
    transaction
        .open_table(HISTORY)
        .map_err(table_error)?
        .insert(sequence_key.as_slice(), encoded_receipt.as_slice())
        .map_err(precommit_storage_error)?;
    {
        let mut meta = transaction.open_table(META).map_err(table_error)?;
        for (key, value) in &roots {
            meta.insert(*key, value.as_bytes())
                .map_err(precommit_storage_error)?;
        }
    }
    if crate::changelog_v3_roots::read_checkpoint_roots_for_write(transaction)? != Some(successor) {
        return Err(corrupt());
    }
    Ok(Staged::Write(step))
}

/// The retained step to `request`'s epoch from its anchor, when the store's
/// lineage is that epoch: the receipt right after the anchor must be it.
fn retained_step(
    transaction: &redb::WriteTransaction,
    history: History,
    request: EpochStepRequestV1,
) -> Result<Option<Step>, StorageError> {
    if history.lineage().leadership_epoch() != request.to_epoch {
        return Ok(None);
    }
    let Some(sequence) = request.anchor_sequence.checked_next() else {
        return Ok(None);
    };
    use crate::source_validation_read::ReceiptRead as _;
    let receipts = transaction.open_table(HISTORY).map_err(table_error)?;
    let Some(receipt) = receipts.receipt(sequence, None)? else {
        return Ok(None);
    };
    if receipt.attribution() != Source::EpochStep {
        return Ok(None);
    }
    let step = step_of_receipt(&receipt)?;
    Ok((step.to_epoch() == request.to_epoch
        && step.predecessor().sequence() == request.anchor_sequence
        && step.predecessor().history_hash() == request.anchor_hash
        && *step.designation_digest() == request.designation_digest)
        .then_some(step))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR-0403 decision 9: the lineage epoch must equal the latest boundary
    /// at or below the tail. A store whose lineage epoch was raised with no
    /// retained step (here its history state and epoch meta rewritten to
    /// epoch + 3) is `CorruptData`, not admitted.
    // req: CPC-027
    #[test]
    fn retained_validation_refuses_a_lineage_epoch_raised_without_a_retained_step() {
        let scope = crate::test_path::ScopedDirectory::new("epoch-raised-no-step");
        let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
        let base = store
            .initialize_fresh_v3_fixture(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                    1_700_000_000_000,
                    [0x76; 10],
                )
                .unwrap(),
            )
            .unwrap();
        let raised_epoch =
            riffdb_storage_api::LeadershipEpochV1::new(base.lineage().leadership_epoch().get() + 3)
                .unwrap();
        let raised = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            base.lineage().database_id(),
            base.lineage().history_incarnation(),
            raised_epoch,
            base.lineage().catalog_digest(),
        )
        .unwrap();
        let forged = base.with_lineage_for_test(raised);
        {
            let write = store.shared.database.begin_write().unwrap();
            {
                let mut meta = write.open_table(META).unwrap();
                for (namespace, value) in [
                    (
                        N::ChangelogHistoryState,
                        riffdb_storage_api::proto_codec::encode_changelog_history_state_v3(forged)
                            .unwrap(),
                    ),
                    (
                        N::LeadershipEpoch,
                        riffdb_storage_api::proto_codec::encode_leadership_epoch_v1(raised_epoch)
                            .unwrap(),
                    ),
                ] {
                    meta.insert(meta_key(namespace).unwrap(), value.as_bytes())
                        .unwrap();
                }
                // The Active admission moves with the lineage, as a step's does.
                meta.insert(
                    AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
                        .metadata_key()
                        .unwrap(),
                    encode_replication_primary_admission(
                        &ReplicationPrimaryAdmissionV1::active_catalog_bound(raised).unwrap(),
                    )
                    .unwrap()
                    .as_bytes(),
                )
                .unwrap();
            }
            write.commit().unwrap();
        }
        let read = store.shared.database.begin_read().unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&read)
                .map(|_| ())
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData
        );
    }

    /// ADR-0403 A1: a root rewritten to claim a higher epoch, raising its
    /// minimum-resume epoch with its lineage so the retained walk starts at
    /// the forged epoch, is refused by cold origin validation at startup:
    /// while the minimum resume is the fresh anchor its epoch is the
    /// initial one.
    // req: CPC-027
    #[test]
    fn a_root_rewritten_to_claim_a_higher_epoch_is_refused_at_open() {
        let scope = crate::test_path::ScopedDirectory::new("epoch-raised-root");
        let path = scope.join("db.redb");
        let mut store = crate::RedbStore::open(&path).unwrap();
        let base = store
            .initialize_fresh_v3_fixture(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                    1_700_000_000_000,
                    [0x77; 10],
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(base.minimum_resume(), base.anchor());
        let cold = |store: &crate::RedbStore| {
            let lease = store.acquire_mutation_lease().unwrap();
            let observation =
                crate::native_source_fresh::StartupOriginReadV1::from_engine(&store.shared, &lease)
                    .unwrap();
            crate::native_source_fresh::validate_bounded_cold_origin(&observation, &lease).map(drop)
        };
        // The genuine fresh store validates.
        cold(&store).unwrap();
        let raised_epoch =
            riffdb_storage_api::LeadershipEpochV1::new(base.lineage().leadership_epoch().get() + 3)
                .unwrap();
        let raised = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            base.lineage().database_id(),
            base.lineage().history_incarnation(),
            raised_epoch,
            base.lineage().catalog_digest(),
        )
        .unwrap();
        let forged = riffdb_storage_api::ChangelogHistoryStateV3::new(
            raised,
            base.anchor(),
            base.tail(),
            base.minimum_resume(),
            raised_epoch,
        )
        .unwrap();
        {
            let write = store.shared.database.begin_write().unwrap();
            {
                let mut meta = write.open_table(META).unwrap();
                for (namespace, value) in [
                    (
                        N::ChangelogHistoryState,
                        riffdb_storage_api::proto_codec::encode_changelog_history_state_v3(forged)
                            .unwrap(),
                    ),
                    (
                        N::LeadershipEpoch,
                        riffdb_storage_api::proto_codec::encode_leadership_epoch_v1(raised_epoch)
                            .unwrap(),
                    ),
                ] {
                    meta.insert(meta_key(namespace).unwrap(), value.as_bytes())
                        .unwrap();
                }
                meta.insert(
                    AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
                        .metadata_key()
                        .unwrap(),
                    encode_replication_primary_admission(
                        &ReplicationPrimaryAdmissionV1::active_catalog_bound(raised).unwrap(),
                    )
                    .unwrap()
                    .as_bytes(),
                )
                .unwrap();
            }
            write.commit().unwrap();
        }
        // The retained walk alone accepts it: the chain starts and ends at
        // the forged epoch.
        {
            let read = store.shared.database.begin_read().unwrap();
            assert!(crate::changelog_v3_roots::validate_retained_history(&read).is_ok());
        }
        drop(store);
        let store = crate::RedbStore::open(&path).unwrap();
        assert!(
            cold(&store).is_err(),
            "a forged minimum-resume epoch at the fresh anchor is refused"
        );
    }

    // req: CPC-027
    #[test]
    fn retained_validation_refuses_a_step_chain_that_does_not_reach_the_lineage_epoch() {
        let scope = crate::test_path::ScopedDirectory::new("epoch-step-retained");
        let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
        let base = store
            .initialize_fresh_v3_fixture(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                    1_700_000_000_000,
                    [0x75; 10],
                )
                .unwrap(),
            )
            .unwrap();
        let epoch = |n: u64| riffdb_storage_api::LeadershipEpochV1::new(n).unwrap();
        let e = base.lineage().leadership_epoch().get();
        let first = Step::at_anchor(base.lineage(), base.tail(), epoch(e + 2), [1; 32]).unwrap();
        let first_receipt = canonical_receipt(&first).unwrap();
        let stepped = base.advance_epoch_step(&first_receipt, &first).unwrap();
        let second =
            Step::at_anchor(stepped.lineage(), stepped.tail(), epoch(e + 4), [2; 32]).unwrap();
        let second_receipt = canonical_receipt(&second).unwrap();
        let twice = stepped
            .advance_epoch_step(&second_receipt, &second)
            .unwrap();

        // The chain reaching the lineage epoch validates.
        let mut steps = RetainedEpochSteps::default();
        steps.observe(&first_receipt, twice).unwrap();
        steps.observe(&second_receipt, twice).unwrap();
        steps.finish(twice).unwrap();
        // The latest step must reach the store's lineage epoch: a lineage
        // raised without its step receipt is refused.
        let mut steps = RetainedEpochSteps::default();
        steps.observe(&first_receipt, twice).unwrap();
        assert!(steps.finish(twice).is_err());
        // A step above the lineage epoch is refused.
        assert!(
            RetainedEpochSteps::default()
                .observe(&second_receipt, stepped)
                .is_err()
        );
        // A step that does not leave the epoch the chain reached: the first
        // must leave the minimum-resume epoch, each later the previous one's.
        assert!(
            RetainedEpochSteps::default()
                .observe(&second_receipt, twice)
                .is_err()
        );
        let mut steps = RetainedEpochSteps::default();
        steps.observe(&first_receipt, twice).unwrap();
        assert!(steps.observe(&first_receipt, twice).is_err());
        // A receipt carrying anything beyond its record's canonical receipt
        // (here a second Audit put) is refused; the canonical one decodes.
        let mut forged = first_receipt.mutations().to_vec();
        forged.push(
            AuthoritativeMutationV3::put(
                N::Audit,
                &crate::keys::encode_audit_key(
                    riffdb_types::AdministrationSequence::new(u64::MAX - 1).unwrap(),
                ),
                None,
                b"x",
            )
            .unwrap(),
        );
        forged.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
        let forged = AuthoritativeTransactionV3::new_for_catalog(
            first_receipt.binding(),
            Source::EpochStep,
            forged,
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        assert!(step_of_receipt(&forged).is_err());
        assert!(step_of_receipt(&first_receipt).unwrap() == first);
    }
}
