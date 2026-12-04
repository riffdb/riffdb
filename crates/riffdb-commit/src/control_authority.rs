//! Admission authority and vote cells of the ADR-0387 control plane.
//!
//! The control-plane binding (`riffdb-replication`) writes these cells; the
//! coordinator reads them. Both live here, at or below the coordinator, so the
//! admission check names no consensus type (CPC-001). A check is atomic loads
//! and a comparison with a supplied clock reading: no await, I/O or lock
//! (decision 5).
//!
//! The authority cell holds the epoch and lease deadline the binding derives
//! from the library's metrics. The vote cell holds the epoch the node's
//! persisted vote maps to; the control store publishes it inside `save_vote`,
//! after the vote is durable and before any vote reply (annex 4.1). Admission
//! needs both: the authority cell follows the metrics asynchronously, so only
//! the vote cell, read after the write is durable, proves the node has not
//! voted past its epoch.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use riffdb_types::LeadershipEpochV1;

/// A reading of the lease clock, in nanoseconds since an arbitrary origin.
///
/// Deadlines and readings must come from the same clock. ADR-0387 decision 7
/// puts it on one that counts suspension: in production the
/// [`BoottimeLeaseClock`] over `CLOCK_BOOTTIME`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AuthorityInstant(u64);

impl AuthorityInstant {
    /// A lease that does not expire: a self-quorum leader that is not
    /// transferring keeps its lease (annex 4.3).
    pub const UNBOUNDED: Self = Self(u64::MAX);

    /// A reading of `nanos` on the lease clock.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Nanoseconds on the lease clock.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }
}

/// The clock admission compares lease deadlines with.
pub trait ControlLeaseClock: Send + Sync + 'static {
    /// The current reading. A clock that cannot be read answers a reading
    /// past every bounded deadline, so an admission check fails closed.
    fn now(&self) -> AuthorityInstant;

    /// The current reading, or `None` when the clock cannot be read. Lease
    /// bookkeeping (offset samples) records only successful readings.
    fn try_now(&self) -> Option<AuthorityInstant> {
        Some(self.now())
    }
}

/// Process-monotonic lease clock.
#[derive(Debug)]
pub struct MonotonicLeaseClock {
    origin: Instant,
}

impl MonotonicLeaseClock {
    /// A clock whose origin is now.
    #[must_use]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    /// The reading for `instant`, saturating before the origin.
    #[must_use]
    pub fn reading(&self, instant: Instant) -> AuthorityInstant {
        let nanos = instant.saturating_duration_since(self.origin).as_nanos();
        AuthorityInstant(u64::try_from(nanos).unwrap_or(u64::MAX - 1))
    }
}

impl Default for MonotonicLeaseClock {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlLeaseClock for MonotonicLeaseClock {
    fn now(&self) -> AuthorityInstant {
        self.reading(Instant::now())
    }
}

/// A source of nanoseconds on a clock that counts suspension: the platform's
/// `CLOCK_BOOTTIME` in production. `None` when it cannot be read.
pub type SuspendingClockSource = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

/// The suspension-counting clock cannot be read; a control plane refuses to
/// start rather than fall back to a clock that stops while suspended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseClockUnavailable;

impl std::fmt::Display for LeaseClockUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the lease clock needs a suspension-counting clock, which is unavailable")
    }
}

impl std::error::Error for LeaseClockUnavailable {}

/// The production lease clock (ADR-0387 decision 7, annex 4.3): readings of a
/// clock that keeps counting while the system is suspended, from an origin
/// taken when it is built. A suspension therefore counts against every lease
/// deadline, while the process-monotonic clock OpenRaft runs on does not see
/// it. A reading that fails afterwards answers a reading past every bounded
/// deadline, so admission fails closed.
pub struct BoottimeLeaseClock {
    origin: u64,
    source: SuspendingClockSource,
}

impl std::fmt::Debug for BoottimeLeaseClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoottimeLeaseClock")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl BoottimeLeaseClock {
    /// A clock over `source`, whose origin is its reading now.
    pub fn new(source: SuspendingClockSource) -> Result<Self, LeaseClockUnavailable> {
        let origin = source().ok_or(LeaseClockUnavailable)?;
        Ok(Self { origin, source })
    }
}

impl ControlLeaseClock for BoottimeLeaseClock {
    fn now(&self) -> AuthorityInstant {
        self.try_now().unwrap_or(AuthorityInstant(u64::MAX - 1))
    }

    fn try_now(&self) -> Option<AuthorityInstant> {
        (self.source)()
            .map(|nanos| AuthorityInstant(nanos.saturating_sub(self.origin).min(u64::MAX - 1)))
    }
}

/// The epoch the node's persisted vote maps to, and the report lock under
/// which a member acknowledges a durable frame and a frontier report reads
/// the vote and the durable received frontier (ADR-0387 annex 4.1).
#[derive(Debug, Default)]
pub struct ControlVoteCell {
    epoch: AtomicU64,
    report: Mutex<()>,
}

impl ControlVoteCell {
    /// A cell with no vote.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            report: Mutex::new(()),
        }
    }

    /// Runs `read` under the report lock with the epoch the persisted vote
    /// maps to, if any. An acknowledgement decided inside `read` and a
    /// frontier report read inside it are ordered: an acknowledged position
    /// is at or below every later report of the node. `read` must be short
    /// and must not block on I/O beyond reading published state.
    pub fn under_report_lock<T>(&self, read: impl FnOnce(Option<LeadershipEpochV1>) -> T) -> T {
        let _report = self.report.lock().unwrap_or_else(PoisonError::into_inner);
        read(LeadershipEpochV1::new(self.load()))
    }

    /// Whether this node may apply or acknowledge a frame of `epoch`
    /// received now: its persisted vote maps to no higher epoch (decision 6a).
    #[must_use]
    pub fn admits_frame_epoch(&self, epoch: LeadershipEpochV1) -> bool {
        self.load() <= epoch.get()
    }

    /// Publishes the epoch a durable vote maps to. A vote never moves back,
    /// so a stale publication cannot lower the cell.
    pub fn publish(&self, epoch: LeadershipEpochV1) {
        schedule_point();
        self.epoch.fetch_max(epoch.get(), Ordering::SeqCst);
    }

    /// The epoch the persisted vote maps to, if any.
    #[must_use]
    pub fn epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.epoch.load(Ordering::SeqCst))
    }

    fn load(&self) -> u64 {
        schedule_point();
        self.epoch.load(Ordering::SeqCst)
    }
}

/// Why admission was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRefusal {
    /// The node holds no admitting epoch, or it is changing.
    Closed,
    /// The data lease ended.
    LeaseExpired,
    /// The persisted vote no longer maps to the admitting epoch.
    VoteMoved,
}

/// One atomic access, a point at which the schedule test may switch threads.
#[inline]
fn schedule_point() {
    #[cfg(test)]
    tests::schedule_point();
}

/// Lock-free cell of the admitting epoch and its lease deadline.
///
/// The cell has exactly one writer for its whole life: the
/// [`AuthorityWriter`] claimed once through
/// [`AdmissionAuthorityCell::try_claim_writer`]. The claim is never released,
/// so a restarted control plane takes a fresh cell, and two writers can never
/// interleave their stores.
#[derive(Debug, Default)]
pub struct AdmissionAuthorityCell {
    epoch: AtomicU64,
    deadline: AtomicU64,
    writer_claimed: AtomicBool,
    /// Every `open` by the writer, for tests that prove a cell stayed shut.
    #[cfg(feature = "test-fixtures")]
    opens: AtomicU64,
}

impl AdmissionAuthorityCell {
    /// A closed cell.
    #[must_use]
    pub const fn closed() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            deadline: AtomicU64::new(0),
            writer_claimed: AtomicBool::new(false),
            #[cfg(feature = "test-fixtures")]
            opens: AtomicU64::new(0),
        }
    }

    /// How many times the writer opened or extended the cell. Test-only.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn opens(&self) -> u64 {
        self.opens.load(Ordering::SeqCst)
    }

    /// Claims the cell's only writer, once. Every later claim is refused.
    #[must_use]
    pub fn try_claim_writer(self: &Arc<Self>) -> Option<AuthorityWriter> {
        self.writer_claimed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .ok()
            .map(|_| AuthorityWriter {
                cell: Arc::clone(self),
            })
    }

    fn store_epoch(&self, value: u64) {
        schedule_point();
        self.epoch.store(value, Ordering::SeqCst);
    }

    fn store_deadline(&self, value: u64) {
        schedule_point();
        self.deadline.store(value, Ordering::SeqCst);
    }

    fn load_epoch(&self) -> u64 {
        schedule_point();
        self.epoch.load(Ordering::SeqCst)
    }

    fn load_deadline(&self) -> u64 {
        schedule_point();
        self.deadline.load(Ordering::SeqCst)
    }

    /// The epoch the cell currently names, open or not yet expired.
    #[must_use]
    pub fn epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.epoch.load(Ordering::SeqCst))
    }

    /// Admits at the returned epoch only while the cell is open, its lease is
    /// unexpired at `now` and the vote cell still maps to that epoch.
    pub fn check(
        &self,
        vote: &ControlVoteCell,
        now: AuthorityInstant,
    ) -> Result<LeadershipEpochV1, AdmissionRefusal> {
        let first = self.load_epoch();
        let deadline = self.load_deadline();
        let second = self.load_epoch();
        let vote = vote.load();
        let Some(epoch) = LeadershipEpochV1::new(first) else {
            return Err(AdmissionRefusal::Closed);
        };
        if second != first {
            return Err(AdmissionRefusal::Closed);
        }
        if deadline != AuthorityInstant::UNBOUNDED.as_nanos() && now.as_nanos() >= deadline {
            return Err(AdmissionRefusal::LeaseExpired);
        }
        if vote != first {
            return Err(AdmissionRefusal::VoteMoved);
        }
        Ok(epoch)
    }
}

/// The only writer of one [`AdmissionAuthorityCell`]. It is not `Clone`, and
/// dropping it closes the cell.
#[derive(Debug)]
pub struct AuthorityWriter {
    cell: Arc<AdmissionAuthorityCell>,
}

impl AuthorityWriter {
    /// Opens, or extends, admission at `epoch` until `deadline`.
    ///
    /// A new epoch is published by closing first, then writing the deadline,
    /// then the epoch, so a reader that sees the same epoch before and after
    /// loading the deadline holds that epoch's deadline.
    pub fn open(&self, epoch: LeadershipEpochV1, deadline: AuthorityInstant) {
        let cell = &self.cell;
        #[cfg(feature = "test-fixtures")]
        cell.opens.fetch_add(1, Ordering::SeqCst);
        // Only this writer stores, so its own load is current.
        if cell.epoch.load(Ordering::SeqCst) != epoch.get() {
            cell.store_epoch(0);
            cell.store_deadline(deadline.as_nanos());
            cell.store_epoch(epoch.get());
        } else {
            cell.store_deadline(deadline.as_nanos());
        }
    }

    /// Closes admission.
    pub fn close(&self) {
        self.cell.store_epoch(0);
        self.cell.store_deadline(0);
    }
}

impl Drop for AuthorityWriter {
    fn drop(&mut self) {
        self.close();
    }
}

/// The epoch one admitted request was admitted at; its release must find the
/// same epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct AdmittedEpoch(LeadershipEpochV1);

impl AdmittedEpoch {
    /// The epoch.
    #[must_use]
    pub const fn epoch(self) -> LeadershipEpochV1 {
        self.0
    }
}

/// Admission and release of authoritative work bound to the control plane
/// (ADR-0387 decision 5, annex 4.1).
///
/// A request is admitted only while the authority cell is open at an epoch
/// the vote cell still maps to, its lease is unexpired, and the node's store
/// already writes at that epoch (a new designation opens a new admission
/// generation only once the data plane has moved to it). A durable result or
/// a read is released only when the same check, made after the write is
/// durable or the read's snapshot is taken, still finds the epoch the request
/// was admitted at. Each check is atomic loads and one clock reading: no
/// await, I/O or lock.
pub struct ControlAdmission {
    authority: Arc<AdmissionAuthorityCell>,
    vote: Arc<ControlVoteCell>,
    clock: Arc<dyn ControlLeaseClock>,
    /// The leadership epoch the store's writes carry; zero while none.
    data_epoch: AtomicU64,
    /// The control plane's authority over its own registrations; with one,
    /// nothing is admitted at an epoch until every member and learner is
    /// registered at it (ADR-0410 decision 4, CPC-012).
    registration: Option<Arc<dyn crate::ControlRegistrationAuthority>>,
    /// The epoch every member and learner was last registered at; zero while
    /// none.
    registered_epoch: AtomicU64,
    /// The epoch whose admission a switchover closed (ADR-0387 Amendment 2
    /// items 1 and 5); zero while none. Nothing is admitted or released at
    /// it: the store's own hand-off record keeps it closed for good, and an
    /// in-memory close before that record reopens only by
    /// [`Self::reopen_after_handoff`].
    handed_off_epoch: AtomicU64,
    /// The accepted-loss entries the hand-off record replaced, which a
    /// revert restores (ADR-0387 Amendment 5 item 1); bounded by the
    /// members limit.
    handoff_permissions: std::sync::Mutex<Vec<riffdb_storage_api::AcceptedLossPermissionV1>>,
}

impl std::fmt::Debug for ControlAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlAdmission")
            .field("authority", &self.authority)
            .field("vote", &self.vote)
            .field("data_epoch", &self.data_epoch)
            .field("registered_epoch", &self.registered_epoch)
            .finish_non_exhaustive()
    }
}

impl ControlAdmission {
    /// Binds admission to `authority` and `vote`, read on `clock`, for a
    /// store whose writes carry `data_epoch`; `None` when it cannot be read,
    /// which admits nothing until [`Self::set_data_epoch`].
    #[must_use]
    pub fn new(
        authority: Arc<AdmissionAuthorityCell>,
        vote: Arc<ControlVoteCell>,
        clock: Arc<dyn ControlLeaseClock>,
        data_epoch: Option<LeadershipEpochV1>,
    ) -> Self {
        Self {
            authority,
            vote,
            clock,
            data_epoch: AtomicU64::new(data_epoch.map_or(0, LeadershipEpochV1::get)),
            registration: None,
            registered_epoch: AtomicU64::new(0),
            handed_off_epoch: AtomicU64::new(0),
            handoff_permissions: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Closes write and read admission at `epoch` for a switchover: before
    /// its hand-off record in memory only, and from that record on for good
    /// (ADR-0387 Amendment 2 items 1, 4 and 5). A later designation moves
    /// the store to another epoch, which this does not close.
    pub fn close_for_handoff(&self, epoch: LeadershipEpochV1) {
        self.handed_off_epoch.store(epoch.get(), Ordering::SeqCst);
    }

    /// Reopens admission at `epoch` after a switchover refused before its
    /// hand-off record, with nothing written (Amendment 2 item 5).
    pub fn reopen_after_handoff(&self, epoch: LeadershipEpochV1) {
        let _ = self.handed_off_epoch.compare_exchange(
            epoch.get(),
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    /// Whether admission is closed for a switchover at the store's epoch, in
    /// memory before the hand-off record or by it (Amendment 2 item 1).
    #[must_use]
    pub fn closed_for_handoff(&self) -> bool {
        let closed = self.handed_off_epoch.load(Ordering::SeqCst);
        closed != 0 && closed == self.data_epoch.load(Ordering::SeqCst)
    }

    /// Keeps the accepted-loss entries a hand-off record replaced.
    pub fn keep_handoff_permissions(
        &self,
        permissions: Vec<riffdb_storage_api::AcceptedLossPermissionV1>,
    ) {
        *self
            .handoff_permissions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = permissions;
    }

    /// The accepted-loss entries the last hand-off record replaced.
    #[must_use]
    pub fn handoff_permissions(&self) -> Vec<riffdb_storage_api::AcceptedLossPermissionV1> {
        self.handoff_permissions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Binds the control plane's registration authority: from then on a
    /// request is admitted at an epoch only once [`Self::mark_registered`]
    /// recorded that every member and learner is registered at it, and the
    /// coordinator commits a control-plane registration only as `authority`
    /// authorizes it (ADR-0410 decision 4 and Amendment 1).
    #[must_use]
    pub fn with_registration(
        mut self,
        authority: Arc<dyn crate::ControlRegistrationAuthority>,
    ) -> Self {
        self.registration = Some(authority);
        self
    }

    /// The bound registration authority, if any.
    #[must_use]
    pub fn registration_authority(&self) -> Option<Arc<dyn crate::ControlRegistrationAuthority>> {
        self.registration.clone()
    }

    /// Records that every member and learner is registered at `epoch`.
    pub fn mark_registered(&self, epoch: LeadershipEpochV1) {
        self.registered_epoch
            .fetch_max(epoch.get(), Ordering::SeqCst);
    }

    /// The epoch every member and learner was last registered at.
    #[must_use]
    pub fn registered_epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.registered_epoch.load(Ordering::SeqCst))
    }

    /// Records that the store now writes at `epoch`: after a promotion or a
    /// continued designation moved it there, never earlier.
    pub fn set_data_epoch(&self, epoch: LeadershipEpochV1) {
        self.data_epoch.fetch_max(epoch.get(), Ordering::SeqCst);
    }

    /// The epoch the store's writes carry.
    #[must_use]
    pub fn data_epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.data_epoch.load(Ordering::SeqCst))
    }

    /// Whether this node may write the epoch step to `to` now: the authority
    /// cell is open at `to` (it leads that term with its own designation
    /// applied, under an unexpired lease) and its vote maps no higher
    /// (ADR-0403 decision 3). The store's data epoch is not consulted: the
    /// step is what moves it.
    #[must_use]
    pub fn step_authorized(&self, to: LeadershipEpochV1) -> bool {
        self.authority.check(&self.vote, self.clock.now()) == Ok(to)
    }

    fn check(&self) -> Result<LeadershipEpochV1, AdmissionRefusal> {
        let epoch = self.authority.check(&self.vote, self.clock.now())?;
        if self.data_epoch.load(Ordering::SeqCst) != epoch.get() {
            return Err(AdmissionRefusal::Closed);
        }
        if self.registration.is_some()
            && self.registered_epoch.load(Ordering::SeqCst) != epoch.get()
        {
            return Err(AdmissionRefusal::Closed);
        }
        if self.handed_off_epoch.load(Ordering::SeqCst) == epoch.get() {
            return Err(AdmissionRefusal::Closed);
        }
        Ok(epoch)
    }

    /// Admits one request.
    pub fn admit(&self) -> Result<AdmittedEpoch, AdmissionRefusal> {
        self.check().map(AdmittedEpoch)
    }

    /// Whether a request admitted at `admitted` may be released now: called
    /// after its write is durable or its snapshot taken. A refusal means the
    /// outcome is unknown to the caller.
    pub fn release(&self, admitted: AdmittedEpoch) -> Result<(), AdmissionRefusal> {
        let epoch = self.check()?;
        if epoch == admitted.0 {
            Ok(())
        } else {
            Err(AdmissionRefusal::Closed)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::{Condvar, Mutex, PoisonError};

    use super::*;

    fn epoch(value: u64) -> LeadershipEpochV1 {
        LeadershipEpochV1::new(value).unwrap()
    }

    /// A suspension, seen as a jump of the suspension-counting source with
    /// no jump of the process-monotonic clock, ends a lease credited before
    /// it (CPC-008); an unreadable source refuses construction and fails
    /// later readings closed.
    #[test]
    fn the_boottime_clock_counts_a_suspension_against_the_lease() {
        let raw = Arc::new(AtomicU64::new(5_000));
        let source: SuspendingClockSource = {
            let raw = Arc::clone(&raw);
            Arc::new(move || {
                let value = raw.load(Ordering::SeqCst);
                (value != u64::MAX).then_some(value)
            })
        };
        let clock = BoottimeLeaseClock::new(source).unwrap();
        let monotonic = MonotonicLeaseClock::new();
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let vote = ControlVoteCell::new();
        vote.publish(epoch(3));
        let writer = cell.try_claim_writer().unwrap();
        writer.open(
            epoch(3),
            AuthorityInstant::from_nanos(clock.now().as_nanos() + 1_000),
        );
        assert_eq!(cell.check(&vote, clock.now()), Ok(epoch(3)));
        let before = monotonic.now();
        raw.fetch_add(10_000, Ordering::SeqCst);
        // The monotonic clock barely moved; the lease clock moved past it.
        assert!(monotonic.now().as_nanos() - before.as_nanos() < 1_000_000_000);
        assert_eq!(clock.now().as_nanos(), 10_000);
        assert_eq!(
            cell.check(&vote, clock.now()),
            Err(AdmissionRefusal::LeaseExpired)
        );
        // A failed reading answers past every bounded deadline.
        raw.store(u64::MAX, Ordering::SeqCst);
        assert_eq!(clock.now().as_nanos(), u64::MAX - 1);
        assert_eq!(clock.try_now(), None);
        assert_eq!(
            BoottimeLeaseClock::new(Arc::new(|| None)).map(|_| ()),
            Err(LeaseClockUnavailable)
        );
    }

    #[test]
    fn admits_only_while_open_unexpired_and_vote_matches() {
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().unwrap();
        let vote = ControlVoteCell::new();
        let now = AuthorityInstant::from_nanos(10);
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::Closed));
        vote.publish(epoch(5));
        writer.open(epoch(5), AuthorityInstant::from_nanos(20));
        assert_eq!(cell.check(&vote, now), Ok(epoch(5)));
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(20)),
            Err(AdmissionRefusal::LeaseExpired)
        );
        vote.publish(epoch(6));
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::VoteMoved));
        vote.publish(epoch(4));
        assert_eq!(vote.epoch(), Some(epoch(6)), "a vote never moves back");
        writer.open(epoch(6), AuthorityInstant::UNBOUNDED);
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(u64::MAX - 1)),
            Ok(epoch(6))
        );
        writer.close();
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::Closed));
    }

    /// ADR-0403 decision 3: the step to E is authorized exactly while the
    /// cell is open at E and the vote maps no higher, whatever epoch the
    /// store writes at; the store's writes stay refused until the step moves
    /// its data epoch to E.
    // req: CPC-027
    #[test]
    fn the_epoch_step_is_authorized_only_at_the_open_cell_epoch() {
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().unwrap();
        let vote = Arc::new(ControlVoteCell::new());
        let admission = ControlAdmission::new(
            Arc::clone(&cell),
            Arc::clone(&vote),
            Arc::new(MonotonicLeaseClock::new()),
            Some(epoch(2)),
        );
        assert!(!admission.step_authorized(epoch(5)), "closed");
        vote.publish(epoch(5));
        writer.open(epoch(5), AuthorityInstant::UNBOUNDED);
        assert!(admission.step_authorized(epoch(5)));
        assert!(!admission.step_authorized(epoch(4)));
        assert!(!admission.step_authorized(epoch(6)));
        // The store still writes at 2: nothing else is admitted before the step.
        assert!(admission.admit().is_err());
        admission.set_data_epoch(epoch(5));
        assert!(admission.admit().is_ok());
        vote.publish(epoch(6));
        assert!(!admission.step_authorized(epoch(5)), "the vote moved on");
    }

    /// CPC-005: a request is released only at the epoch it was admitted at.
    /// Admitted at e, then the cell, the vote and the store's data epoch all
    /// move to E: every check passes at E, yet the request admitted at e is
    /// refused, so its outcome is unknown rather than released under a later
    /// epoch's authority.
    // req: CPC-005
    #[test]
    fn a_release_is_refused_once_the_admission_epoch_moved_on() {
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().unwrap();
        let vote = Arc::new(ControlVoteCell::new());
        let admission = ControlAdmission::new(
            Arc::clone(&cell),
            Arc::clone(&vote),
            Arc::new(MonotonicLeaseClock::new()),
            Some(epoch(3)),
        );
        vote.publish(epoch(3));
        writer.open(epoch(3), AuthorityInstant::UNBOUNDED);
        let admitted = admission.admit().unwrap();
        assert_eq!(admitted.epoch(), epoch(3));
        assert_eq!(admission.release(admitted), Ok(()));
        vote.publish(epoch(7));
        writer.open(epoch(7), AuthorityInstant::UNBOUNDED);
        admission.set_data_epoch(epoch(7));
        let later = admission.admit().unwrap();
        assert_eq!(later.epoch(), epoch(7), "the check itself passes at 7");
        assert_eq!(admission.release(later), Ok(()));
        assert_eq!(
            admission.release(admitted),
            Err(AdmissionRefusal::Closed),
            "a request admitted at 3 is never released at 7"
        );
    }

    struct NoAuthority;
    impl crate::ControlRegistrationAuthority for NoAuthority {
        fn authorizes(
            &self,
            _: LeadershipEpochV1,
            _: riffdb_types::ReplicationSourceHoldIdV1,
        ) -> bool {
            false
        }
        fn is_member_hold(&self, _: riffdb_types::ReplicationSourceHoldIdV1) -> bool {
            false
        }
    }

    /// ADR-0410 decision 4 (CPC-012): with the control plane's registration
    /// authority bound, nothing is admitted at an epoch until every member
    /// and learner is registered at it; a registration at an earlier epoch
    /// admits nothing at a later one, and the registered epoch never moves
    /// back.
    // req: CPC-012
    #[test]
    fn nothing_is_admitted_at_an_epoch_before_its_registrations() {
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().unwrap();
        let vote = Arc::new(ControlVoteCell::new());
        let admission = ControlAdmission::new(
            Arc::clone(&cell),
            Arc::clone(&vote),
            Arc::new(MonotonicLeaseClock::new()),
            Some(epoch(4)),
        )
        .with_registration(Arc::new(NoAuthority));
        assert!(admission.registration_authority().is_some());
        vote.publish(epoch(4));
        writer.open(epoch(4), AuthorityInstant::UNBOUNDED);
        assert_eq!(admission.registered_epoch(), None);
        assert!(admission.admit().is_err(), "not yet registered");
        assert!(admission.step_authorized(epoch(4)), "the step is not gated");
        admission.mark_registered(epoch(4));
        assert_eq!(admission.registered_epoch(), Some(epoch(4)));
        assert!(admission.admit().is_ok());
        vote.publish(epoch(5));
        writer.open(epoch(5), AuthorityInstant::UNBOUNDED);
        admission.set_data_epoch(epoch(5));
        assert!(admission.admit().is_err(), "registered at 4, not at 5");
        admission.mark_registered(epoch(3));
        assert_eq!(admission.registered_epoch(), Some(epoch(4)));
        admission.mark_registered(epoch(5));
        assert!(admission.admit().is_ok());
    }

    #[test]
    fn a_cell_has_one_writer_for_life_and_dropping_it_closes_the_cell() {
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let vote = ControlVoteCell::new();
        vote.publish(epoch(3));
        let writer = cell.try_claim_writer().expect("first claim");
        assert!(cell.try_claim_writer().is_none(), "a second writer");
        writer.open(epoch(3), AuthorityInstant::UNBOUNDED);
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(1)),
            Ok(epoch(3))
        );
        drop(writer);
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(1)),
            Err(AdmissionRefusal::Closed)
        );
        assert!(
            cell.try_claim_writer().is_none(),
            "the claim is never released"
        );
    }

    /// Hands each atomic access of the threads under test a turn in a fixed
    /// order, so one run executes exactly one interleaving of the real code.
    struct Scheduler {
        turn: Mutex<(Vec<usize>, usize)>,
        changed: Condvar,
    }

    struct Actor {
        scheduler: Arc<Scheduler>,
        id: usize,
        holding: bool,
    }

    thread_local! {
        static ACTOR: RefCell<Option<Actor>> = const { RefCell::new(None) };
    }

    fn release(actor: &mut Actor) {
        if actor.holding {
            let mut turn = actor
                .scheduler
                .turn
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            turn.1 += 1;
            actor.holding = false;
            actor.scheduler.changed.notify_all();
        }
    }

    pub(super) fn schedule_point() {
        ACTOR.with(|cell| {
            let mut slot = cell.borrow_mut();
            let Some(actor) = slot.as_mut() else {
                return;
            };
            release(actor);
            let scheduler = Arc::clone(&actor.scheduler);
            let mut turn = scheduler
                .turn
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            while turn.0.get(turn.1) != Some(&actor.id) {
                turn = scheduler
                    .changed
                    .wait(turn)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            actor.holding = true;
        });
    }

    fn enter(scheduler: &Arc<Scheduler>, id: usize) {
        ACTOR.with(|cell| {
            *cell.borrow_mut() = Some(Actor {
                scheduler: Arc::clone(scheduler),
                id,
                holding: false,
            });
        });
    }

    fn leave() {
        ACTOR.with(|cell| {
            if let Some(mut actor) = cell.borrow_mut().take() {
                release(&mut actor);
            }
        });
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Open(u64, u64),
        Close,
    }

    /// Every ordering of `counts[i]` accesses by actor `i`.
    fn orders(counts: &[usize]) -> Vec<Vec<usize>> {
        let total: usize = counts.iter().sum();
        let mut out = Vec::new();
        let mut current = Vec::with_capacity(total);
        let mut left = counts.to_vec();
        fn walk(left: &mut [usize], current: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            if left.iter().all(|count| *count == 0) {
                out.push(current.clone());
                return;
            }
            for actor in 0..left.len() {
                if left[actor] > 0 {
                    left[actor] -= 1;
                    current.push(actor);
                    walk(left, current, out);
                    current.pop();
                    left[actor] += 1;
                }
            }
        }
        walk(&mut left, &mut current, &mut out);
        assert!(out.len() <= 50_000, "schedule space stays bounded");
        out
    }

    const INITIAL: (u64, u64) = (5, 100);
    const READER: usize = 0;
    const WRITER: usize = 1;
    const VOTER: usize = 2;
    const READER_ACCESSES: usize = 4;

    /// Runs every interleaving of one `check` at `now`, a writer performing
    /// `steps` in order on the real cell, and (if any) one vote publication,
    /// from a cell open at `INITIAL` with the vote at `INITIAL.0`.
    ///
    /// An admitted epoch must name a pair the writer published with a
    /// deadline after `now`, and an epoch the vote cell held.
    fn explore(steps: &[Step], vote: Option<u64>, now: u64) -> (usize, usize) {
        let mut writer_epoch = INITIAL.0;
        let mut published = vec![INITIAL];
        let mut writer_accesses = 0;
        for step in steps {
            match *step {
                Step::Open(epoch, deadline) => {
                    writer_accesses += if epoch == writer_epoch { 1 } else { 3 };
                    writer_epoch = epoch;
                    published.push((epoch, deadline));
                }
                Step::Close => {
                    writer_accesses += 2;
                    writer_epoch = 0;
                }
            }
        }
        let counts = [
            READER_ACCESSES,
            writer_accesses,
            usize::from(vote.is_some()),
        ];
        let schedules = orders(&counts);
        let mut admitted = 0;
        for order in &schedules {
            let cell = Arc::new(AdmissionAuthorityCell::closed());
            let writer = cell.try_claim_writer().unwrap();
            writer.open(epoch(INITIAL.0), AuthorityInstant::from_nanos(INITIAL.1));
            let votes = Arc::new(ControlVoteCell::new());
            votes.publish(epoch(INITIAL.0));
            let scheduler = Arc::new(Scheduler {
                turn: Mutex::new((order.clone(), 0)),
                changed: Condvar::new(),
            });

            let reader = {
                let (cell, votes, scheduler) = (
                    Arc::clone(&cell),
                    Arc::clone(&votes),
                    Arc::clone(&scheduler),
                );
                std::thread::spawn(move || {
                    enter(&scheduler, READER);
                    let result = cell.check(&votes, AuthorityInstant::from_nanos(now));
                    leave();
                    result
                })
            };
            let writing = {
                let (scheduler, steps) = (Arc::clone(&scheduler), steps.to_vec());
                std::thread::spawn(move || {
                    enter(&scheduler, WRITER);
                    for step in steps {
                        match step {
                            Step::Open(value, deadline) => {
                                writer.open(epoch(value), AuthorityInstant::from_nanos(deadline));
                            }
                            Step::Close => writer.close(),
                        }
                    }
                    leave();
                    // Returned, so its closing drop is outside the schedule.
                    writer
                })
            };
            let voting = vote.map(|value| {
                let (votes, scheduler) = (Arc::clone(&votes), Arc::clone(&scheduler));
                std::thread::spawn(move || {
                    enter(&scheduler, VOTER);
                    votes.publish(epoch(value));
                    leave();
                })
            });
            let result = reader.join().unwrap();
            let writer = writing.join().unwrap();
            if let Some(voting) = voting {
                voting.join().unwrap();
            }
            drop(writer);

            if let Ok(epoch) = result {
                admitted += 1;
                let value = epoch.get();
                assert!(
                    published
                        .iter()
                        .any(|(published, deadline)| *published == value && now < *deadline),
                    "{steps:?} vote {vote:?} now {now}: admitted {value} with no published \
                     unexpired deadline under order {order:?}"
                );
                assert!(
                    value == INITIAL.0 || Some(value) == vote,
                    "admitted {value}, an epoch the vote cell never held"
                );
            }
        }
        (schedules.len(), admitted)
    }

    /// The real `check`, `open`, `close` and `publish`, under every
    /// interleaving of one reader, a writer performing two consecutive
    /// operations, and a vote publication. All accesses are sequentially
    /// consistent, so these interleavings are every execution.
    #[test]
    fn every_interleaving_of_the_real_cell_admits_only_a_published_pair() {
        let scenarios: [(&[Step], Option<u64>); 6] = [
            (&[Step::Open(6, 50), Step::Open(7, 300)], Some(7)),
            (&[Step::Open(6, 50), Step::Open(7, 300)], Some(6)),
            (&[Step::Close, Step::Open(6, 200)], Some(6)),
            (&[Step::Open(5, 200), Step::Open(6, 50)], Some(6)),
            (&[Step::Open(6, 50), Step::Close], Some(6)),
            (&[Step::Open(5, 60), Step::Close], None),
        ];
        let mut explored = 0;
        let mut admitted = 0;
        for (steps, vote) in scenarios {
            for now in [0, 55, 75, 150, 250] {
                let (runs, admits) = explore(steps, vote, now);
                explored += runs;
                admitted += admits;
            }
        }
        assert!(explored > 10_000, "explored {explored} interleavings");
        assert!(admitted > 0, "some interleavings admit");
    }
}
