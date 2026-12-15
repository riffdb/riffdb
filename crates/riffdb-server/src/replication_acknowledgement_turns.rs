//! Coalesced follower acknowledgement turns (ADR-0296 Amendment 1 decision 1).
//!
//! At most one preparation or writer turn per follower is in flight. An
//! acknowledgement arriving meanwhile is recorded as pending and coalesces
//! into the next turn, which runs at the highest position received; it is
//! never refused for overlapping. The source's single storage slot is shared
//! by all followers, so turns of different followers wait for one another
//! instead of being refused. A turn holds that slot only while it works: a
//! paced turn releases it for each pacing rest and reacquires it for its next
//! bounded page, so another follower's turn waits at most one page or writer
//! turn, never a rest. The slot table is bounded by the source's hold limit,
//! and a cancelled turn releases its slot.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};

use riffdb_commit::seam_ports::{self, SeamInstant};
use riffdb_storage_api::{ChangelogCursorErrorV3 as Refusal, StorageError, StorageErrorKind};
use tokio::sync::watch;

/// One follower's acknowledgement, as the turns coalesce it.
pub(crate) trait Coalesced: Copy + Send {
    /// Whether having recorded `self` already records `wanted`.
    fn covers(&self, wanted: &Self) -> bool;
    /// The one acknowledgement recording both, or `None` when they cannot be
    /// merged (another lineage); the caller then keeps `later`.
    fn merge(self, later: Self) -> Option<Self>;
}

/// A recorded acknowledgement covers an equal one, or any lower position of
/// the same follower and lineage: its turn proved the follower's chain
/// through the higher position, and the stream's cursor open still checks the
/// lower position's hash before serving from it.
impl Coalesced for riffdb_storage_api::ReplicationFollowerAcknowledgementV3 {
    fn covers(&self, wanted: &Self) -> bool {
        let (done, wanted) = (self.hold(), wanted.hold());
        done.id() == wanted.id()
            && done.lineage() == wanted.lineage()
            && (done.fence() == wanted.fence()
                || done.fence().sequence() > wanted.fence().sequence())
    }

    fn merge(self, later: Self) -> Option<Self> {
        let (earlier, newer) = (self.hold(), later.hold());
        if earlier.id() != newer.id() || earlier.lineage() != newer.lineage() {
            return None;
        }
        Some(if newer.fence().sequence() >= earlier.fence().sequence() {
            later
        } else {
            self
        })
    }
}

struct Slot<P> {
    running: bool,
    pending: Option<P>,
    recorded: Option<P>,
    changed: watch::Sender<u64>,
}

impl<P: Coalesced> Slot<P> {
    /// No turn runs, nothing unrecorded is pending, and no one waits. A
    /// pending acknowledgement the record covers is dropped first.
    fn is_idle(&mut self) -> bool {
        if let (Some(recorded), Some(pending)) = (self.recorded, self.pending)
            && recorded.covers(&pending)
        {
            self.pending = None;
        }
        !self.running && self.pending.is_none() && self.changed.receiver_count() == 0
    }

    fn new() -> Self {
        Self {
            running: false,
            pending: None,
            recorded: None,
            changed: watch::channel(0).0,
        }
    }
}

pub(crate) struct AcknowledgementTurns<K, P> {
    slots: Mutex<HashMap<K, Slot<P>>>,
    /// The source's one acknowledgement storage slot.
    serial: Arc<tokio::sync::Mutex<()>>,
    limit: usize,
}

fn unavailable() -> Refusal {
    StorageError::new(StorageErrorKind::Unavailable, None).into()
}

impl<K: Copy + Eq + Hash + Send, P: Coalesced> AcknowledgementTurns<K, P> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            serial: Arc::new(tokio::sync::Mutex::new(())),
            limit,
        }
    }

    /// Records `wanted` for follower `key`: by a turn this call runs, or by
    /// the turn already in flight or the next one, which another caller may
    /// run. Ends `Unavailable` at `deadline` or when the table is full.
    pub(crate) async fn acknowledge<F, Fut>(
        &self,
        key: K,
        wanted: P,
        deadline: SeamInstant,
        turn: F,
    ) -> Result<(), Refusal>
    where
        F: Fn(P, SerialTurn) -> Fut,
        Fut: Future<Output = Result<(), Refusal>>,
    {
        loop {
            let mut changed = match self.next(key, wanted)? {
                Next::Recorded => return Ok(()),
                Next::Run(current) => return self.run(key, current, deadline, &turn).await,
                Next::Wait(changed) => changed,
            };
            seam_ports::timeout_at(deadline, changed.changed())
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?;
        }
    }

    /// Decides under the table lock, which no await holds.
    fn next(&self, key: K, wanted: P) -> Result<Next<P>, Refusal> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if !slots.contains_key(&key) && slots.len() >= self.limit {
            return Err(unavailable());
        }
        let slot = slots.entry(key).or_insert_with(Slot::new);
        if slot
            .recorded
            .is_some_and(|recorded| recorded.covers(&wanted))
        {
            if slot.is_idle() {
                slots.remove(&key);
            }
            return Ok(Next::Recorded);
        }
        if slot.running {
            // Coalesces into the next turn, at the highest position.
            slot.pending = Some(merged(slot.pending, wanted));
            return Ok(Next::Wait(slot.changed.subscribe()));
        }
        let current = merged(slot.pending.take(), wanted);
        slot.running = true;
        Ok(Next::Run(current))
    }

    /// Runs one turn at `current`, which covers the caller's acknowledgement.
    /// The guard ends the turn however this returns, cancellation included.
    async fn run<F, Fut>(
        &self,
        key: K,
        current: P,
        deadline: SeamInstant,
        turn: &F,
    ) -> Result<(), Refusal>
    where
        F: Fn(P, SerialTurn) -> Fut,
        Fut: Future<Output = Result<(), Refusal>>,
    {
        let mut guard = TurnGuard {
            turns: self,
            key,
            recorded: None,
        };
        let serial = SerialTurn::acquire(Arc::clone(&self.serial), deadline).await?;
        turn(current, serial).await?;
        guard.recorded = Some(current);
        Ok(())
    }

    #[cfg(test)]
    fn slots(&self) -> usize {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// A turn's hold on the source's one acknowledgement storage slot. The turn
/// owns it; dropping it, however the turn ends, frees the slot.
pub(crate) struct SerialTurn {
    serial: Arc<tokio::sync::Mutex<()>>,
    held: Option<tokio::sync::OwnedMutexGuard<()>>,
    deadline: SeamInstant,
}

impl SerialTurn {
    async fn acquire(
        serial: Arc<tokio::sync::Mutex<()>>,
        deadline: SeamInstant,
    ) -> Result<Self, Refusal> {
        let held = seam_ports::timeout_at(deadline, Arc::clone(&serial).lock_owned())
            .await
            .map_err(|_| unavailable())?;
        Ok(Self {
            serial,
            held: Some(held),
            deadline,
        })
    }

    /// Awaits `rest` with the slot free, then takes the slot back for the
    /// turn's next bounded step. The caller releases any storage custody the
    /// slot guards before resting. Ends `Unavailable` at the turn's deadline.
    pub(crate) async fn rest<T>(&mut self, rest: impl Future<Output = T>) -> Result<T, Refusal> {
        drop(self.held.take());
        let rested = rest.await;
        self.held = Some(
            seam_ports::timeout_at(self.deadline, Arc::clone(&self.serial).lock_owned())
                .await
                .map_err(|_| unavailable())?,
        );
        Ok(rested)
    }
}

enum Next<P> {
    Recorded,
    Run(P),
    Wait(watch::Receiver<u64>),
}

fn merged<P: Coalesced>(pending: Option<P>, wanted: P) -> P {
    pending
        .and_then(|pending| pending.merge(wanted))
        .unwrap_or(wanted)
}

/// Ends a turn: records what it recorded, wakes the waiters, one of which
/// runs the next turn, and drops an idle follower's slot.
struct TurnGuard<'a, K: Copy + Eq + Hash, P: Coalesced> {
    turns: &'a AcknowledgementTurns<K, P>,
    key: K,
    recorded: Option<P>,
}

impl<K: Copy + Eq + Hash, P: Coalesced> Drop for TurnGuard<'_, K, P> {
    fn drop(&mut self) {
        let mut slots = self
            .turns
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(slot) = slots.get_mut(&self.key) else {
            return;
        };
        slot.running = false;
        if let Some(recorded) = self.recorded {
            slot.recorded = Some(merged(slot.recorded, recorded));
        }
        slot.changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        if slot.is_idle() {
            slots.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    // req: REP-003, REP-006, END-008
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Ack(u64);

    impl Coalesced for Ack {
        fn covers(&self, wanted: &Self) -> bool {
            self.0 >= wanted.0
        }
        fn merge(self, later: Self) -> Option<Self> {
            Some(Self(self.0.max(later.0)))
        }
    }

    /// Stands in for the source's single storage slot: a turn that overlaps
    /// another is refused, as `begin_replication_follower_acknowledgement_v3`
    /// refuses one, and every recorded position is kept in order.
    #[derive(Default)]
    struct StorageSlot {
        busy: AtomicBool,
        recorded: Mutex<Vec<u64>>,
        entered: Notify,
        release: Notify,
        hold_first: AtomicBool,
    }

    impl StorageSlot {
        /// Works holding the turn's storage slot to the end.
        async fn turn(&self, ack: Ack, _serial: SerialTurn) -> Result<(), Refusal> {
            if self.busy.swap(true, Ordering::AcqRel) {
                return Err(unavailable());
            }
            if self.hold_first.swap(false, Ordering::AcqRel) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.recorded.lock().unwrap().push(ack.0);
            self.busy.store(false, Ordering::Release);
            Ok(())
        }
    }

    impl StorageSlot {
        /// One bounded step under the storage slot: refused if it overlaps.
        fn page(&self) -> Result<(), Refusal> {
            if self.busy.swap(true, Ordering::AcqRel) {
                return Err(unavailable());
            }
            self.busy.store(false, Ordering::Release);
            Ok(())
        }
    }

    fn deadline() -> SeamInstant {
        seam_ports::now() + std::time::Duration::from_secs(30)
    }

    /// ADR-0296 Amendment 1 decision 1: an acknowledgement arriving during
    /// an in-flight turn is not refused; it coalesces with the others that
    /// arrived meanwhile into one next turn at the highest position.
    #[tokio::test]
    async fn an_acknowledgement_during_an_in_flight_turn_is_recorded_by_the_next_turn() {
        let turns = Arc::new(AcknowledgementTurns::<u8, Ack>::new(4));
        let slot = Arc::new(StorageSlot::default());
        slot.hold_first.store(true, Ordering::Release);
        let first = {
            let (turns, slot) = (Arc::clone(&turns), Arc::clone(&slot));
            tokio::spawn(async move {
                turns
                    .acknowledge(1, Ack(10), deadline(), |ack, serial| slot.turn(ack, serial))
                    .await
            })
        };
        slot.entered.notified().await;
        // Two later acknowledgements of the same follower arrive while the
        // first turn is in flight.
        let later = [Ack(20), Ack(30)].map(|ack| {
            let (turns, slot) = (Arc::clone(&turns), Arc::clone(&slot));
            tokio::spawn(async move {
                turns
                    .acknowledge(1, ack, deadline(), |ack, serial| slot.turn(ack, serial))
                    .await
            })
        });
        // Let both register as pending before the first turn ends.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        slot.release.notify_one();
        first.await.unwrap().expect("the first turn records");
        for handle in later {
            handle.await.unwrap().expect("not refused for overlapping");
        }
        assert_eq!(*slot.recorded.lock().unwrap(), vec![10, 30]);
        assert_eq!(turns.slots(), 0, "an idle follower keeps no slot");
    }

    /// Turns of different followers share the one storage slot: the second
    /// waits for the first instead of being refused.
    #[tokio::test]
    async fn another_followers_turn_waits_for_the_storage_slot() {
        let turns = Arc::new(AcknowledgementTurns::<u8, Ack>::new(4));
        let slot = Arc::new(StorageSlot::default());
        slot.hold_first.store(true, Ordering::Release);
        let first = {
            let (turns, slot) = (Arc::clone(&turns), Arc::clone(&slot));
            tokio::spawn(async move {
                turns
                    .acknowledge(1, Ack(10), deadline(), |ack, serial| slot.turn(ack, serial))
                    .await
            })
        };
        slot.entered.notified().await;
        let second = {
            let (turns, slot) = (Arc::clone(&turns), Arc::clone(&slot));
            tokio::spawn(async move {
                turns
                    .acknowledge(2, Ack(5), deadline(), |ack, serial| slot.turn(ack, serial))
                    .await
            })
        };
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        slot.release.notify_one();
        first.await.unwrap().unwrap();
        second.await.unwrap().expect("waits, not refused");
        assert_eq!(*slot.recorded.lock().unwrap(), vec![10, 5]);
    }

    /// ADR-0296 Amendment 1 decision 1: a paced turn frees the storage slot
    /// for its pacing rest, so another follower's foreground acknowledgement
    /// is recorded while the first still rests, waiting at most one bounded
    /// step, never the rest.
    #[tokio::test]
    async fn a_foreground_acknowledgement_is_recorded_while_another_followers_paced_turn_rests() {
        let turns = Arc::new(AcknowledgementTurns::<u8, Ack>::new(4));
        let slot = Arc::new(StorageSlot::default());
        let resting = Arc::new(Notify::new());
        let rest_ends = Arc::new(Notify::new());
        let paced = {
            let (turns, slot) = (Arc::clone(&turns), Arc::clone(&slot));
            let (resting, rest_ends) = (Arc::clone(&resting), Arc::clone(&rest_ends));
            tokio::spawn(async move {
                turns
                    .acknowledge(1, Ack(10), deadline(), |ack, mut serial| {
                        let (slot, resting, rest_ends) = (&slot, &resting, &rest_ends);
                        async move {
                            // One bounded page, a pacing rest, then the last page.
                            slot.page()?;
                            serial
                                .rest(async {
                                    resting.notify_one();
                                    rest_ends.notified().await;
                                })
                                .await?;
                            slot.page()?;
                            slot.turn(ack, serial).await
                        }
                    })
                    .await
            })
        };
        resting.notified().await;
        // The caught-up follower's turn runs and is recorded during the rest.
        let foreground = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            turns.acknowledge(2, Ack(5), deadline(), |ack, serial| slot.turn(ack, serial)),
        )
        .await
        .expect("the foreground turn never waits out another follower's rest");
        foreground.expect("recorded");
        assert_eq!(*slot.recorded.lock().unwrap(), vec![5]);
        rest_ends.notify_one();
        paced
            .await
            .unwrap()
            .expect("the paced turn resumes and records");
        assert_eq!(*slot.recorded.lock().unwrap(), vec![5, 10]);
        assert_eq!(turns.slots(), 0);
    }

    /// A recorded position answers a repeat at or below it without a turn; a
    /// failed turn records nothing, and the table refuses past its bound.
    #[tokio::test]
    async fn the_slot_table_is_bounded_and_a_failed_turn_records_nothing() {
        let turns = AcknowledgementTurns::<u8, Ack>::new(1);
        let refused = turns
            .acknowledge(1, Ack(3), deadline(), |_, _| async { Err(unavailable()) })
            .await;
        assert!(refused.is_err());
        assert_eq!(turns.slots(), 0);
        let blocker = Notify::new();
        let busy = turns.acknowledge(1, Ack(4), deadline(), |_, _| async {
            blocker.notified().await;
            Ok(())
        });
        let other = async {
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            let full = turns
                .acknowledge(2, Ack(1), deadline(), |_, _| async { Ok(()) })
                .await;
            blocker.notify_one();
            full
        };
        let (busy, full) = tokio::join!(busy, other);
        busy.unwrap();
        assert!(full.is_err(), "a second follower past the bound is refused");
    }
}
