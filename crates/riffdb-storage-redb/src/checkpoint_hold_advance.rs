//! Follower hold advances carried by a transaction that already materializes
//! the published journal suffix or closes the store (`ADR-0413` Amendment 2).
//!
//! The source-control owner offers at most one advance per attached follower
//! hold. A carrying transaction (the background checkpoint, the barrier drain,
//! a direct write's drain, or the final clean close) takes the offers whose
//! hold last persisted at least [`HOLD_ADVANCE_INTERVAL`] ago, stages each
//! one after its last frame with ADR-0296 decision 6's rechecks, and appends
//! no receipt. A failed check skips that hold and never fails the carrying
//! transaction. It adds no frame kind, transaction, fsync or checkpoint.
//!
//! An offer holds the server's acknowledgement admission until it is
//! withdrawn or the transaction that took it commits or aborts. Offers are
//! taken and withdrawn under one slot lock, and an offer is admitted under
//! that same lock, so once a cutover freeze withdrew the offers no new one
//! exists until the freeze ends (Amendment 2 decision 2).

use super::registered_ack;
use super::*;

/// The least time between two persisted advances of one hold (`ADR-0413`
/// Amendment 1 decision 3, Amendment 2 decision 5).
pub(crate) const HOLD_ADVANCE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

type HoldId = riffdb_storage_api::ReplicationSourceHoldIdV1;

/// The server's admission an offer holds: dropped when the offer is
/// withdrawn or the transaction that took it ends.
pub(crate) type HoldAdvanceAdmission = Box<dyn Send + Sync>;

struct Offer {
    lineage: riffdb_storage_api::ChangelogLineageV3,
    point: riffdb_storage_api::ChangelogHistoryPointV3,
    _admission: Option<HoldAdvanceAdmission>,
}

#[derive(Default)]
struct Slot {
    offer: Option<Offer>,
    /// When this hold last persisted through a carrying commit.
    last: Option<std::time::Instant>,
    /// The persisted hold bytes the offer was made against.
    prior: Option<Vec<u8>>,
}

/// One persisted advance a carrying commit made: the hold, its exact before
/// and after bytes, and the commit's published root and epoch are the
/// owner's (Amendment 2 decision 4).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HoldAdvanceOutcome {
    pub(crate) hold: HoldId,
    pub(crate) before: Vec<u8>,
    pub(crate) after: Vec<u8>,
}

/// What the source-control owner may rebase across (Amendment 2 decision 4):
/// the advances the current write transaction staged, then the epoch its
/// commit moved to with them, when nothing else in the commit moved it.
#[derive(Default)]
struct Rebase {
    staged: Option<std::sync::Arc<[HoldAdvanceOutcome]>>,
    moved: Option<(u64, std::sync::Arc<[HoldAdvanceOutcome]>)>,
}

/// The points a primary process's replication source counted in memory for
/// its follower holds (`ADR-0413` Amendment 1 decisions 1 and 2): each hold,
/// the source lineage it was received under, and the point. Health, the
/// registration maintenance step included, judges a follower from these
/// (Amendment 1 decision 5); retention never reads them (decision 4).
pub trait CountedAcknowledgementSource: Send + Sync {
    /// Every counted point, at most one per hold.
    fn counted(
        &self,
    ) -> Vec<(
        HoldId,
        riffdb_storage_api::ChangelogLineageV3,
        riffdb_storage_api::ChangelogHistoryPointV3,
    )>;
}

/// The offer slots, one per hold, at most the source's hold limit.
#[derive(Default)]
pub(crate) struct HoldAdvanceOffers {
    slots: Mutex<std::collections::BTreeMap<HoldId, Slot>>,
    rebase: Mutex<Rebase>,
    /// The in-memory points of the replication source composed over this
    /// store most recently; none before, when every follower is judged from
    /// its persisted hold.
    counted: Mutex<Option<std::sync::Arc<dyn CountedAcknowledgementSource>>>,
    /// Makes the next carrying commit also write another `RetainedHistory`
    /// row, as a drained frame that is not an append would.
    #[cfg(test)]
    pub(crate) other_retained_write_for_test: std::sync::atomic::AtomicBool,
    /// Carrying commits that persisted at least one advance, for tests.
    carried: AtomicU64,
    /// Persisted advances, for tests.
    advances: AtomicU64,
}

/// The offers one carrying transaction took. Dropping it releases their
/// admissions; [`Self::committed`] first records what persisted.
pub(crate) struct CarriedHoldAdvances {
    taken: Vec<(HoldId, Offer, Vec<u8>)>,
    staged: Vec<HoldAdvanceOutcome>,
    stale: Vec<HoldId>,
}

impl HoldAdvanceOffers {
    fn slots(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, std::collections::BTreeMap<HoldId, Slot>>, StorageError>
    {
        self.slots
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// Whether `hold` knows the persisted bytes an offer is made against.
    pub(crate) fn knows_prior(&self, hold: HoldId) -> Result<bool, StorageError> {
        Ok(self
            .slots()?
            .get(&hold)
            .is_some_and(|slot| slot.prior.is_some()))
    }

    /// Offers `hold`'s advance to `point`, replacing an untaken offer. `admit`
    /// runs under the slot lock and answers `None` while a cutover freeze is
    /// open, when nothing is offered. `prior` is the persisted hold the offer
    /// is made against, when the slot does not already know it. False when
    /// nothing was offered.
    pub(crate) fn offer(
        &self,
        hold: HoldId,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        point: riffdb_storage_api::ChangelogHistoryPointV3,
        prior: Option<Vec<u8>>,
        admit: impl FnOnce() -> Option<Option<HoldAdvanceAdmission>>,
    ) -> Result<bool, StorageError> {
        let mut slots = self.slots()?;
        let limit = usize::try_from(MAX_REPLICATION_SOURCE_HOLDS_V1).unwrap_or(usize::MAX);
        if !slots.contains_key(&hold) && slots.len() >= limit {
            slots.retain(|_, slot| slot.offer.is_some());
            if slots.len() >= limit {
                return Ok(false);
            }
        }
        let slot = slots.entry(hold).or_default();
        if let Some(current) = &slot.offer
            && current.lineage == lineage
            && current.point.sequence() >= point.sequence()
        {
            return Ok(true);
        }
        if slot.prior.is_none() {
            let Some(prior) = prior else {
                return Ok(false);
            };
            slot.prior = Some(prior);
        }
        let Some(admission) = admit() else {
            return Ok(false);
        };
        slot.offer = Some(Offer {
            lineage,
            point,
            _admission: admission,
        });
        Ok(true)
    }

    /// Withdraws every untaken offer, releasing its admission (the cutover
    /// freeze, Amendment 2 decision 2). A poisoned slot lock is recovered,
    /// so no untaken offer, nor its admission, outlives the freeze's start.
    /// The admissions drop after the lock is released.
    pub(crate) fn withdraw(&self) {
        let withdrawn = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values_mut()
            .filter_map(|slot| slot.offer.take())
            .collect::<Vec<_>>();
        drop(withdrawn);
    }

    /// Takes the offers due at `now` for one carrying transaction. A
    /// poisoned slot lock takes none: the carrying transaction commits
    /// without an advance, and no new offer is made.
    pub(crate) fn take_due(&self, now: std::time::Instant) -> CarriedHoldAdvances {
        let Ok(mut slots) = self.slots() else {
            return CarriedHoldAdvances::none();
        };
        let taken = slots
            .iter_mut()
            .filter(|(_, slot)| {
                slot.offer.is_some()
                    && slot.last.is_none_or(|last| {
                        now.saturating_duration_since(last) >= HOLD_ADVANCE_INTERVAL
                    })
            })
            .filter_map(|(hold, slot)| {
                let prior = slot.prior.clone()?;
                Some((*hold, slot.offer.take()?, prior))
            })
            .collect();
        CarriedHoldAdvances {
            taken,
            staged: Vec::new(),
            stale: Vec::new(),
        }
    }

    /// Moves the qualification epoch once for a commit carrying the staged
    /// advances. When `rebasable`, nothing else in the commit moved the
    /// epoch, so the advances are recorded against the epoch moved to. The
    /// move and the record are made under one lock, so an owner that read
    /// the moved epoch and then reads the record sees it. Any later move,
    /// including the one a failed commit makes, leaves the record stale.
    pub(crate) fn move_epoch(&self, epoch: &AtomicU64, rebasable: bool) {
        let mut rebase = self
            .rebase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let staged = rebase.staged.take();
        let moved = epoch
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .ok()
            .and_then(|previous| previous.checked_add(1));
        rebase.moved = moved
            .filter(|moved| rebasable && *moved != u64::MAX)
            .zip(staged);
    }

    /// The advances whose carrying commit alone moved the epoch to `epoch`.
    pub(crate) fn rebase_at(&self, epoch: u64) -> Option<std::sync::Arc<[HoldAdvanceOutcome]>> {
        let rebase = self.rebase.lock().ok()?;
        rebase
            .moved
            .as_ref()
            .filter(|(moved, _)| *moved == epoch)
            .map(|(_, outcomes)| std::sync::Arc::clone(outcomes))
    }

    /// Carrying commits that persisted an advance, and persisted advances.
    pub(crate) fn counts(&self) -> (u64, u64) {
        (
            self.carried.load(Ordering::Acquire),
            self.advances.load(Ordering::Acquire),
        )
    }

    /// Binds the in-memory points of the replication source composed over
    /// this store, replacing an earlier composition's.
    pub(crate) fn bind_counted(&self, source: std::sync::Arc<dyn CountedAcknowledgementSource>) {
        *self
            .counted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(source);
    }

    /// The in-memory points counted now; empty before a source is bound.
    pub(crate) fn counted(
        &self,
    ) -> Vec<(
        HoldId,
        riffdb_storage_api::ChangelogLineageV3,
        riffdb_storage_api::ChangelogHistoryPointV3,
    )> {
        let source = self
            .counted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        source.map(|source| source.counted()).unwrap_or_default()
    }
}

impl CarriedHoldAdvances {
    /// No offer was taken.
    pub(crate) const fn none() -> Self {
        Self {
            taken: Vec::new(),
            staged: Vec::new(),
            stale: Vec::new(),
        }
    }

    /// Whether a hold row was staged: the carrying commit then moves the
    /// qualification epoch once.
    pub(crate) fn wrote(&self) -> bool {
        !self.staged.is_empty()
    }

    /// [`Self::committed`] at the current instant.
    pub(crate) fn committed_now(self, offers: &HoldAdvanceOffers) -> Vec<HoldAdvanceOutcome> {
        self.committed(offers, std::time::Instant::now())
    }

    /// Stages each taken offer in `transaction` after its last frame, before
    /// any receipt of its own (Amendment 2 decision 2). True when a hold row
    /// was written: the caller's commit then moves the qualification epoch.
    /// A failed check skips that hold; only a storage failure fails the
    /// carrying transaction, as any of its own reads would.
    pub(crate) fn stage(
        &mut self,
        shared: &SharedRedb,
        transaction: &WriteTransaction,
    ) -> Result<bool, StorageError> {
        if self.taken.is_empty()
            || shared.write_fenced.load(Ordering::Acquire)
            || shared.cutover_sealed()
            || shared.is_follower_mode()
        {
            self.taken.clear();
            return Ok(false);
        }
        let Some(history) =
            crate::changelog_v3_roots::read_checkpoint_roots_for_write(transaction)?
        else {
            self.taken.clear();
            return Ok(false);
        };
        let mut holds = transaction.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let receipts = transaction.open_table(HISTORY).map_err(table_error)?;
        for (hold, offer, prior) in &self.taken {
            let key = Hold::storage_key_for(*hold, Kind::FollowerAcknowledgement);
            let current = holds
                .get(key.as_slice())
                .map_err(precommit_storage_error)?
                .map(|row| row.value().to_vec());
            if current.as_deref() != Some(prior.as_slice()) {
                self.stale.push(*hold);
                continue;
            }
            let Some(encoded) = advanced(*hold, offer, prior, history, &receipts)? else {
                continue;
            };
            holds
                .insert(key.as_slice(), encoded.as_slice())
                .map_err(precommit_storage_error)?;
            self.staged.push(HoldAdvanceOutcome {
                hold: *hold,
                before: prior.clone(),
                after: encoded,
            });
        }
        Ok(!self.staged.is_empty())
    }

    /// The carrying transaction committed: records what persisted and
    /// releases the admissions.
    pub(crate) fn committed(
        self,
        offers: &HoldAdvanceOffers,
        now: std::time::Instant,
    ) -> Vec<HoldAdvanceOutcome> {
        if let Ok(mut slots) = offers.slots() {
            for outcome in &self.staged {
                let slot = slots.entry(outcome.hold).or_default();
                slot.last = Some(now);
                slot.prior = Some(outcome.after.clone());
            }
            for hold in &self.stale {
                if let Some(slot) = slots.get_mut(hold) {
                    slot.prior = None;
                }
            }
        }
        if !self.staged.is_empty() {
            offers.carried.fetch_add(1, Ordering::AcqRel);
            offers.advances.fetch_add(
                u64::try_from(self.staged.len()).unwrap_or(u64::MAX),
                Ordering::AcqRel,
            );
        }
        self.staged
    }
}

/// The hold's successor bytes at the lower of `offer`'s point and the
/// transaction's last receipt, or `None` when a check fails: ADR-0296
/// decision 6's rechecks on the in-transaction row and history.
fn advanced(
    hold: HoldId,
    offer: &Offer,
    prior: &[u8],
    history: History,
    receipts: &impl crate::source_validation_read::ReceiptRead,
) -> Result<Option<Vec<u8>>, StorageError> {
    let Ok(state) = decode_replication_source_hold(prior) else {
        return Ok(None);
    };
    let state = *state.value();
    let current = match state {
        State::Legacy(hold) => hold,
        State::Registered(policy) if policy.phase() == Phase::Attached => policy.hold(),
        State::Registered(_) => return Ok(None),
    };
    // A follower lagging behind an epoch step acknowledges under the lineage
    // it has applied (ADR-0403 decision 6). As the acknowledgement path does
    // (ADR-0296), its point is accepted when the hold continues into it and it
    // continues into the history; the receipt check below binds the point to
    // this history's chain.
    if current.id() != hold
        || current.kind() != Kind::FollowerAcknowledgement
        || !offer.lineage.continues_into(history.lineage())
        || !current.lineage().continues_into(offer.lineage)
    {
        return Ok(None);
    }
    let tail = history.tail();
    let fence = if offer.point.sequence() >= tail.sequence() {
        if offer.point.sequence() == tail.sequence() && offer.point != tail {
            return Ok(None);
        }
        tail
    } else {
        let Some(receipt) = receipts.receipt(offer.point.sequence(), None)? else {
            return Ok(None);
        };
        let Ok(summary) = crate::changelog_v3::ValidatedReceiptSummaryV3::from_receipt(&receipt)
        else {
            return Ok(None);
        };
        if summary.point() != offer.point {
            return Ok(None);
        }
        offer.point
    };
    if !history.minimum_resume().precedes_or_equals(fence)
        || fence.sequence() <= current.fence().sequence()
        || !current.fence().precedes_or_equals(fence)
    {
        return Ok(None);
    }
    let successor = Hold::new(hold, Kind::FollowerAcknowledgement, offer.lineage, fence);
    let encoded = match state {
        State::Legacy(_) => encode_replication_source_hold_v1(successor),
        State::Registered(policy) => match registered_ack::advance(policy, successor, history) {
            Ok(policy) => encode_replication_source_hold_v2(policy),
            Err(_) => return Ok(None),
        },
    };
    Ok(encoded.ok().map(|encoded| encoded.as_bytes().to_vec()))
}

impl SharedRedb {
    /// Takes the due offers and stages them in a transaction that has just
    /// materialized the published suffix or is the final clean close
    /// (`ADR-0413` Amendment 2 decision 1).
    pub(crate) fn stage_carried_hold_advances(
        &self,
        transaction: &WriteTransaction,
    ) -> Result<CarriedHoldAdvances, StorageError> {
        let mut carried = self.hold_advance_offers.take_due(std::time::Instant::now());
        carried.stage(self, transaction)?;
        // One write transaction exists at a time, so the staged advances are
        // this transaction's until its commit moves the epoch.
        self.hold_advance_offers
            .rebase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .staged = carried
            .wrote()
            .then(|| std::sync::Arc::from(carried.staged.as_slice()));
        Ok(carried)
    }

    /// The footprint a carrying transaction adds for the advances it staged:
    /// one epoch move, which the owner may rebase across when the commit's
    /// other mutations alone would have kept the epoch (decision 4).
    pub(crate) fn carried_hold_footprint(
        &self,
        carried: &CarriedHoldAdvances,
    ) -> crate::source_continuation::SourceContinuationFootprint {
        use crate::source_continuation::SourceContinuationFootprint as Footprint;
        if !carried.wrote() {
            return Footprint::fresh();
        }
        #[cfg(test)]
        if self
            .hold_advance_offers
            .other_retained_write_for_test
            .swap(false, Ordering::AcqRel)
        {
            let mut footprint = Footprint::carried_hold_advance();
            footprint.combine(Footprint::unknown());
            return footprint;
        }
        Footprint::carried_hold_advance()
    }
}

#[cfg(test)]
#[path = "checkpoint_hold_advance_tests.rs"]
mod tests;
