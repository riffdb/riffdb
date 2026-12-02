//! A closed source policy continuation, one bounded transition per coordinator turn.
use super::*;
use riffdb_storage_api::{
    ReplicationAdministrationActionV1 as Action, ReplicationAdministrationOriginV1 as Origin,
    ReplicationRegistrationMaintenancePort, ReplicationRegistrationMaintenanceResultV1 as ResultV1,
    ReplicationSourceHoldV2 as Policy,
};
use riffdb_types::{ReplicationFollowerAuditTargetV1, Timestamp};

impl ReplicationRegistrationMaintenancePort for RedbOperationalPorts {
    fn advance_prepared_follower_acknowledgement_v3(
        &self,
        request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
    ) -> Result<bool, Refusal> {
        let control = self.shared_source_control()?;
        let mut owner = match control.try_lock() {
            Ok(owner) => owner,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(storage_error(StorageErrorKind::InvariantViolation).into());
            }
        };
        owner.verify_follower_acknowledgement_admission()?;
        if owner.acknowledgement_active != Some(request.hold()) {
            return Ok(false);
        }
        // The prepared acknowledgement's writer turn is on the release path
        // and is neither delayed by nor charged to pacing (ADR-0296
        // Amendment 1).
        owner.advance_prepared_follower_acknowledgement(request.hold())
    }

    fn maintain_replication_registration(
        &self,
        timestamp: Timestamp,
    ) -> Result<ResultV1, StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let barrier = Barrier::acquire(Arc::clone(&self.shared))?;
        let history = barrier.observation().history;
        // Budget exhaustion is judged as health judges it (`ADR-0413`
        // Amendment 1 decision 5): a lazily persisted hold trailing past its
        // budget records no degradation for a follower whose in-memory point
        // is within it.
        let acknowledged = self.shared.hold_advance_offers.counted();
        let selected = select(&barrier.root, history, &acknowledged)?;
        let Some((prior, expires)) = selected else {
            return Ok(ResultV1::Idle);
        };
        let write = barrier.begin()?;
        if !expires {
            let after = Policy::new(
                prior.hold(),
                prior.registered_at(),
                prior.budget(),
                prior.expires_at(),
                prior.phase(),
                Some(history.tail()),
            )
            .map_err(value_error)?;
            let encoded =
                encode_replication_source_hold_v2(after).map_err(crate::error::codec_error)?;
            let (receipt, _) = prepare_control_receipt(
                write.transaction()?,
                history,
                Source::ReplicationSourceHold,
            )?;
            write
                .transaction()?
                .open_table(SOURCE_HOLDS)
                .map_err(table_error)?
                .insert(after.hold().storage_key().as_slice(), encoded.as_bytes())
                .map_err(precommit_storage_error)?;
            crash_edge("registration-health-staged");
            receipt.stage(write.transaction()?)?;
            write.validate()?;
            crash_edge("registration-health-receipted");
            write.commit_retention()?;
            crash_edge("registration-health-committed");
            return Ok(ResultV1::HealthRecorded(Box::new(after)));
        }
        // Selection requires a previously durable degradation point. This step
        // revalidated source links under a fresh barrier after its publication;
        // no caller-selected policy or inferred authentication can enter expiry.
        let hold = prior.hold();
        let lineage = hold.lineage();
        let target = ReplicationFollowerAuditTargetV1::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            hold.id(),
        )
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let after = Policy::new(
            hold,
            prior.registered_at(),
            prior.budget(),
            prior.expires_at(),
            Phase::Retired,
            prior.degraded_at(),
        )
        .map_err(value_error)?;
        let registration = prior
            .registered_at()
            .frontier()
            .administration()
            .map_or(0, |s| s.get())
            .checked_add(1)
            .and_then(AdministrationSequence::new)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        administration::commit_transition(
            write,
            timestamp,
            Action::ExpireFollower,
            target,
            Some(State::Registered(prior)),
            after,
            Origin::ConfiguredExpiry { registration },
        )
        .map(ResultV1::Expired)
    }
}

fn select(
    root: &crate::checkpoint_root::CheckpointRoot,
    history: History,
    acknowledged: &[crate::changelog_v3_cursor::progress::CountedAcknowledgementV3],
) -> Result<Option<(Policy, bool)>, StorageError> {
    use crate::changelog_v3_cursor::progress::{Counting, budget_judged_hold};
    let counting = Counting::InMemoryElsePersisted(acknowledged);
    let holds = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
    if holds.len().map_err(precommit_storage_error)? > MAX_REPLICATION_SOURCE_HOLDS_V1 {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    for row in holds.iter().map_err(precommit_storage_error)? {
        let (_, bytes) = row.map_err(precommit_storage_error)?;
        let State::Registered(policy) = *decode_replication_source_hold(bytes.value())
            .map_err(crate::error::codec_error)?
            .value()
        else {
            continue;
        };
        if policy.phase() == Phase::Retired {
            continue;
        }
        let hold = policy.hold();
        let memory = (hold.kind()
            == riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement
            && policy.phase() == Phase::Attached)
            .then(|| counting.counted(hold.id(), history))
            .flatten();
        let exhausted = policy
            .budget()
            .observe(budget_judged_hold(counting, hold, memory, history), history)
            .map_err(value_error)?
            .is_exhausted();
        let expired = policy
            .expires_at()
            .is_some_and(|expiry| Some(expiry) <= history.tail().frontier().application());
        if (exhausted || expired) && policy.degraded_at().is_none() {
            return Ok(Some((policy, false)));
        }
        if expired && policy.degraded_at().is_some() {
            return Ok(Some((policy, true)));
        }
    }
    Ok(None)
}
