//! Closed storage failures and safe semantic-construction failures.

use std::error::Error;
use std::fmt;

use riffdb_types::{CanonicalCodecError, CapabilityGrantError, IncidentId};

/// The closed engine-neutral storage failure taxonomy.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum StorageErrorKind {
    /// The backend proved that the requested operation did not commit.
    Unavailable,
    /// The backend cannot prove whether a commit became durable.
    CommitStatusUnknown,
    /// Durable bytes or cross-record structure are corrupt.
    CorruptData,
    /// A storage, key, record, or schema version is unsupported.
    IncompatibleFormat,
    /// A semantic storage hard bound was exceeded.
    LimitExceeded,
    /// An impossible typed transition or structural state was requested.
    InvariantViolation,
    /// A sequence or epoch cannot advance without wrapping.
    SequenceExhausted,
    /// Requested history was retired by retention and is no longer retained.
    HistoryPruned,
    /// A request-scoped identity conflicted with an existing durable lifecycle
    /// (for example, a duplicate `request_id` on an audit transition).
    RequestConflict,
    /// Required pruned authoritative history has no covering exact projection
    /// source (`ADR-0324` D22, `ADR-0392` D7/D15).
    SourceUnavailable,
}

impl StorageErrorKind {
    /// Returns stable, public-safe diagnostic text.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::Unavailable => "storage operation was not committed",
            Self::CommitStatusUnknown => "storage commit status is unknown",
            Self::CorruptData => "stored data is corrupt",
            Self::IncompatibleFormat => "stored data uses an incompatible format",
            Self::LimitExceeded => "storage semantic limit exceeded",
            Self::InvariantViolation => "storage invariant violated",
            Self::SequenceExhausted => "storage sequence is exhausted",
            Self::HistoryPruned => "requested history has been pruned",
            Self::RequestConflict => "request identity conflicts with an existing lifecycle",
            Self::SourceUnavailable => "required authoritative projection source is unavailable",
        }
    }

    /// Stable snake_case code, as operator-facing refusals carry it in
    /// `storage_error`. Renaming a variant never changes its code.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::CommitStatusUnknown => "commit_status_unknown",
            Self::CorruptData => "corrupt_data",
            Self::IncompatibleFormat => "incompatible_format",
            Self::LimitExceeded => "limit_exceeded",
            Self::InvariantViolation => "invariant_violation",
            Self::SequenceExhausted => "sequence_exhausted",
            Self::HistoryPruned => "history_pruned",
            Self::RequestConflict => "request_conflict",
            Self::SourceUnavailable => "source_unavailable",
        }
    }
}

/// The closed operator remedy an [`StorageErrorKind::IncompatibleFormat`]
/// refusal names (`ADR-0381` decision 11, `ADR-0399` decision 3). It carries
/// no path, alias or stored value.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum FormatRemedy {
    /// The store, backup or archive was written by another release or build
    /// and this release provides no upgrade from it (`ADR-0399` decision 3):
    /// keep the earlier binary to read the old data and create a new
    /// database with this release.
    CreateNewDatabase,
    /// The store, backup or archive was written by a newer release: its
    /// decoded retained identity has a greater storage epoch, or the same
    /// epoch and a greater active writer (`ADR-0401`). The database is
    /// current; run the release that wrote it, or a later one.
    UseNewerRelease,
}

impl FormatRemedy {
    /// Stable symbolic name, for structured logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CreateNewDatabase => "create_new_database",
            Self::UseNewerRelease => "use_newer_release",
        }
    }

    /// Stable snake_case token of the operator action, as structured log
    /// `fix` attributes carry it.
    #[must_use]
    pub const fn fix(self) -> &'static str {
        match self {
            Self::CreateNewDatabase => "create_a_new_database_with_this_release",
            Self::UseNewerRelease => "run_the_newer_release_that_wrote_this_database",
        }
    }

    /// Stable, public-safe operator guidance naming the remedy.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::CreateNewDatabase => {
                "unsupported_format: this release does not open data written by another release; keep the earlier binary to read it and create a new database"
            }
            Self::UseNewerRelease => NEWER_RELEASE_DIAGNOSTIC,
        }
    }
}

/// The diagnostic suffix of a file at the database path that is not a RiffDB
/// store. It names no path, identity or stored value.
const NOT_A_STORE_DIAGNOSTIC: &str = "; unsupported_format: the file at the database path is not a RiffDB store; reason=not_a_store; action=create_new_database";

/// The fixed operator diagnostic of a store, backup or archive written by a
/// newer release (`ADR-0401` decision 2). It names no path or stored value.
pub const NEWER_RELEASE_DIAGNOSTIC: &str = "this database was written by a newer RiffDB release; run that release or a later one; this release changed nothing";

/// Why an [`StorageErrorKind::IncompatibleFormat`] refusal was raised
/// (`ADR-0399` decision 3, `ADR-0401`). The cause lets an operator-facing
/// refusal name what was actually found.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum FormatRefusalCause {
    /// Format markers, a backup or an archive of an earlier release or of
    /// another build.
    EarlierRelease,
    /// Format markers or a backup whose decoded identity is newer than this
    /// binary's (`ADR-0401`); always paired with
    /// [`FormatRemedy::UseNewerRelease`].
    NewerRelease,
    /// The store's markers are this release's but its catalog is not V3 or its
    /// origin is not `FreshV3`.
    UnsupportedOrigin,
    /// A secondary-index row in an encoding this release does not read.
    EarlierIndexRowEncoding,
    /// A saga row, saga journal frame or `.sagalog` in an encoding this
    /// release does not read.
    EarlierSagaEncoding,
    /// A file at the database path that no release wrote: it has no format
    /// marker and is not a redb container. No retained identity is guessed
    /// (`AFC-003`); always paired with [`FormatRemedy::CreateNewDatabase`].
    NotAStore,
}

impl FormatRefusalCause {
    /// Stable symbolic name, for structured logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EarlierRelease => "earlier_release",
            Self::NewerRelease => "newer_release",
            Self::UnsupportedOrigin => "unsupported_origin",
            Self::EarlierIndexRowEncoding => "earlier_row_encoding",
            Self::EarlierSagaEncoding => "earlier_saga_encoding",
            Self::NotAStore => "not_a_store",
        }
    }
}

/// Why a write was refused for storage capacity (`ADR-0420` decision 8). The
/// closed set is also the closed reason of the `RDB-LOG-0311` daemon event; it
/// carries no key, value, path or principal.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum StorageCapacityRefusal {
    /// The composite overlay stayed at its admission bound until the write's
    /// bounded wait for the in-flight checkpoint expired. Retryable:
    /// `Overloaded`, `RDB-CAPACITY-0101`.
    OverlayCeiling,
    /// A checkpoint, extent allocation or bounded in-memory storage
    /// structure failed for exhausted storage capacity. Writes are refused
    /// until an operator frees storage or retains less:
    /// `StorageCapacityExhausted`, `RDB-CAPACITY-0102`.
    StorageExhausted,
}

impl StorageCapacityRefusal {
    /// The closed `RDB-LOG-0311` reason token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OverlayCeiling => "overlay_ceiling",
            Self::StorageExhausted => "storage_exhausted",
        }
    }
}

/// How much earlier than a write's own deadline storage stops waiting for
/// capacity, so its refusal reaches the caller before the transport's timer
/// for the same deadline cancels the call.
pub const WRITE_ADMISSION_REFUSAL_LEAD: std::time::Duration = std::time::Duration::from_millis(100);

/// How long a write that no request deadline bounds may wait for capacity.
pub const UNREQUESTED_WRITE_ADMISSION_WAIT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Whether the request a write belongs to was cancelled; a cancelled
/// request's wait for storage capacity ends at once.
pub trait WriteAdmissionCancellation: Send + Sync {
    /// Whether the request is cancelled now.
    fn is_cancelled(&self) -> bool;
}

impl WriteAdmissionCancellation for std::sync::atomic::AtomicBool {
    fn is_cancelled(&self) -> bool {
        self.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Either of two requests' cancellation ends a group's shared wait.
struct EitherCancelled(
    std::sync::Arc<dyn WriteAdmissionCancellation>,
    std::sync::Arc<dyn WriteAdmissionCancellation>,
);

impl WriteAdmissionCancellation for EitherCancelled {
    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled() || self.1.is_cancelled()
    }
}

/// The writer whose wait for capacity storage is running: it learns when the
/// wait starts and ends, and may end it early (`ADR-0420` decision 8). The
/// sole command writer uses it so its intake keeps answering queued work
/// while the writer waits, and so a shutdown or fence ends the wait promptly.
pub trait WriteAdmissionObserver: Send + Sync {
    /// The write starts (`true`) or stops (`false`) waiting, off the writer
    /// lease, for an in-flight checkpoint.
    fn waiting(&self, waiting: bool);

    /// Whether the writer has ended every wait it started (it is stopping or
    /// fenced). An ended wait is over, as a cancelled one is.
    fn ended(&self) -> bool;
}

std::thread_local! {
    /// The observer of the writer that owns this thread, if any; see
    /// [`observe_write_admission_on_this_thread`].
    static THREAD_WRITE_ADMISSION_OBSERVER: std::cell::RefCell<
        Option<std::sync::Arc<dyn WriteAdmissionObserver>>,
    > = const { std::cell::RefCell::new(None) };
}

/// The observer this thread's writer installed, if any.
fn thread_write_admission_observer() -> Option<std::sync::Arc<dyn WriteAdmissionObserver>> {
    THREAD_WRITE_ADMISSION_OBSERVER.with(|observer| observer.borrow().clone())
}

/// Makes `observer` observe every wait for capacity that a write begun on
/// this thread makes, until the returned guard drops (`ADR-0420` decision 8).
///
/// The sole command writer installs its observer on its own dedicated thread.
/// A wait a write makes there without a request wait of its own (a direct
/// audit's begin, a control-plane write's wait for an in-flight checkpoint,
/// even under the writer lease) then reports to the writer's intake exactly
/// as its command waits do, and its observer may end the waits it can end.
pub fn observe_write_admission_on_this_thread(
    observer: std::sync::Arc<dyn WriteAdmissionObserver>,
) -> ThreadWriteAdmissionObserver {
    let previous =
        THREAD_WRITE_ADMISSION_OBSERVER.with(|current| current.borrow_mut().replace(observer));
    ThreadWriteAdmissionObserver {
        previous,
        _thread_bound: std::marker::PhantomData,
    }
}

/// Keeps a thread's writer observer installed; dropping it restores the
/// observer it replaced. It never leaves the thread it was made on.
#[must_use = "the observer is installed until the guard drops"]
pub struct ThreadWriteAdmissionObserver {
    previous: Option<std::sync::Arc<dyn WriteAdmissionObserver>>,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for ThreadWriteAdmissionObserver {
    fn drop(&mut self) {
        let previous = self.previous.take();
        THREAD_WRITE_ADMISSION_OBSERVER.with(|current| *current.borrow_mut() = previous);
    }
}

/// Reports a wait to its observer from start to end; see
/// [`WriteAdmissionWait::awaiting`].
#[must_use = "the wait is reported until the guard drops"]
pub struct WriteAdmissionAwaiting(Option<std::sync::Arc<dyn WriteAdmissionObserver>>);

impl WriteAdmissionAwaiting {
    /// Reports to this thread's writer observer, if one is installed, that
    /// a write on this thread waits for an in-flight checkpoint until the
    /// returned guard drops. Storage holds it across a wait that no
    /// [`WriteAdmissionWait`] bounds, such as a direct write's wait under
    /// the writer lease.
    pub fn on_this_thread() -> Self {
        Self::reporting(thread_write_admission_observer())
    }

    fn reporting(observer: Option<std::sync::Arc<dyn WriteAdmissionObserver>>) -> Self {
        if let Some(observer) = &observer {
            observer.waiting(true);
        }
        Self(observer)
    }
}

impl Drop for WriteAdmissionAwaiting {
    fn drop(&mut self) {
        if let Some(observer) = &self.0 {
            observer.waiting(false);
        }
    }
}

/// How a write reaches storage, which decides what it waits for before it may
/// begin (`ADR-0420` decision 8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteAdmissionLane {
    /// A journal frame of a durability epoch: it waits while the overlay is
    /// above its admission bound or a full extent awaits rotation.
    Journaled,
    /// A direct redb commit: it waits while any checkpoint is in flight.
    Direct,
}

/// How long one write may wait, off the writer lease, for storage to admit it
/// (`ADR-0420` decision 8): until its request's own deadline, less
/// [`WRITE_ADMISSION_REFUSAL_LEAD`], until its request is cancelled, or until
/// its observer ends it. A write still waiting then is refused before
/// durability as [`StorageCapacityRefusal::OverlayCeiling`].
#[derive(Clone)]
pub struct WriteAdmissionWait {
    until: std::time::Instant,
    cancelled: Option<std::sync::Arc<dyn WriteAdmissionCancellation>>,
    observer: Option<std::sync::Arc<dyn WriteAdmissionObserver>>,
}

impl WriteAdmissionWait {
    /// A wait bounded by the request deadline `deadline` and nothing else.
    #[must_use]
    pub fn until(deadline: std::time::Instant) -> Self {
        Self {
            until: deadline
                .checked_sub(WRITE_ADMISSION_REFUSAL_LEAD)
                .unwrap_or(deadline),
            cancelled: None,
            observer: None,
        }
    }

    /// The wait of a write no request deadline bounds (maintenance, sagas,
    /// background work): [`UNREQUESTED_WRITE_ADMISSION_WAIT`] from now.
    #[must_use]
    pub fn unrequested() -> Self {
        let now = std::time::Instant::now();
        Self {
            until: now
                .checked_add(UNREQUESTED_WRITE_ADMISSION_WAIT)
                .unwrap_or(now),
            cancelled: None,
            observer: None,
        }
    }

    /// The earlier-ending of two waits; the cancellation of either ends it,
    /// and the first observer observes it.
    #[must_use]
    pub fn earliest(self, other: Self) -> Self {
        let until = self.until.min(other.until);
        let cancelled = match (self.cancelled, other.cancelled) {
            (Some(first), Some(second)) => {
                let both: std::sync::Arc<dyn WriteAdmissionCancellation> =
                    std::sync::Arc::new(EitherCancelled(first, second));
                Some(both)
            }
            (first, second) => first.or(second),
        };
        Self {
            until,
            cancelled,
            observer: self.observer.or(other.observer),
        }
    }

    /// Also ends the wait once `cancelled` reports the request cancelled.
    #[must_use]
    pub fn cancelled_by(
        mut self,
        cancelled: std::sync::Arc<dyn WriteAdmissionCancellation>,
    ) -> Self {
        self.cancelled = Some(cancelled);
        self
    }

    /// Reports the wait to `observer`, which may also end it.
    #[must_use]
    pub fn observed_by(mut self, observer: std::sync::Arc<dyn WriteAdmissionObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// The wait's own observer, else the observer of the writer that owns
    /// the calling thread ([`observe_write_admission_on_this_thread`]).
    fn observer(&self) -> Option<std::sync::Arc<dyn WriteAdmissionObserver>> {
        self.observer
            .clone()
            .or_else(thread_write_admission_observer)
    }

    /// Reports to the observer, if any, that the write waits off the writer
    /// lease until the returned guard drops. Storage holds it across each
    /// wait for an in-flight checkpoint, and only then.
    pub fn awaiting(&self) -> WriteAdmissionAwaiting {
        WriteAdmissionAwaiting::reporting(self.observer())
    }

    /// The instant the wait ends at the latest.
    #[must_use]
    pub const fn ends_at(&self) -> std::time::Instant {
        self.until
    }

    /// Whether the wait is over: its end has passed, its request was
    /// cancelled or its observer ended it.
    #[must_use]
    pub fn is_over(&self) -> bool {
        std::time::Instant::now() >= self.until || self.is_cancelled()
    }

    /// Whether the wait's request was cancelled or its observer ended it.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.is_request_cancelled() || self.observer().is_some_and(|observer| observer.ended())
    }

    /// Whether the wait's own request was cancelled. An observer that ended
    /// the wait did not cancel the request.
    #[must_use]
    pub fn is_request_cancelled(&self) -> bool {
        self.cancelled
            .as_ref()
            .is_some_and(|cancelled| cancelled.is_cancelled())
    }

    /// Whether this wait can be ended early by cancellation or its observer.
    #[must_use]
    pub fn is_cancellable(&self) -> bool {
        self.cancelled.is_some() || self.observer().is_some()
    }
}

impl fmt::Debug for WriteAdmissionWait {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WriteAdmissionWait")
            .field("until", &self.until)
            .field("cancellable", &self.cancelled.is_some())
            .field("observed", &self.observer.is_some())
            .finish()
    }
}

/// A safe failure crossing the semantic storage boundary.
#[derive(Clone, Eq, PartialEq)]
pub struct StorageError {
    kind: StorageErrorKind,
    incident_id: Option<IncidentId>,
    remedy: Option<FormatRemedy>,
    cause: Option<FormatRefusalCause>,
    /// The decoded retained and binary identities of a format refusal
    /// (`ADR-0399` decision 3, AFC-009); manifest identities only, never a
    /// path or stored value.
    format_refusal: Option<crate::DurableFormatPreflightError>,
    /// Set when the failure is a storage capacity refusal (`ADR-0420`
    /// decision 8).
    capacity: Option<StorageCapacityRefusal>,
}

impl StorageError {
    /// Constructs a closed storage failure with optional opaque correlation.
    #[must_use]
    pub const fn new(kind: StorageErrorKind, incident_id: Option<IncidentId>) -> Self {
        Self {
            kind,
            incident_id,
            remedy: None,
            cause: None,
            format_refusal: None,
            capacity: None,
        }
    }

    /// A write refused before durability for storage capacity. Its kind is
    /// [`StorageErrorKind::Unavailable`]: nothing was committed.
    #[must_use]
    pub const fn capacity_refused(reason: StorageCapacityRefusal) -> Self {
        Self::new(StorageErrorKind::Unavailable, None).with_capacity_refusal(reason)
    }

    /// Marks this failure as caused by `reason`, keeping its kind: a commit
    /// that failed for exhausted storage stays uncertain.
    #[must_use]
    pub const fn with_capacity_refusal(mut self, reason: StorageCapacityRefusal) -> Self {
        self.capacity = Some(reason);
        self
    }

    /// The storage capacity refusal this failure is, if any.
    #[must_use]
    pub const fn capacity_refusal(&self) -> Option<StorageCapacityRefusal> {
        self.capacity
    }

    /// An [`StorageErrorKind::IncompatibleFormat`] refusal naming the closed
    /// remedy and the cause that was found.
    #[must_use]
    pub const fn incompatible_format(remedy: FormatRemedy, cause: FormatRefusalCause) -> Self {
        Self {
            kind: StorageErrorKind::IncompatibleFormat,
            incident_id: None,
            remedy: Some(remedy),
            cause: Some(cause),
            format_refusal: None,
            capacity: None,
        }
    }

    /// The typed unsupported-format refusal of a decoded retained identity,
    /// carrying both identities, its remedy and its cause.
    pub(crate) const fn unsupported_format(
        refusal: crate::DurableFormatPreflightError,
        remedy: FormatRemedy,
        cause: FormatRefusalCause,
    ) -> Self {
        Self {
            kind: StorageErrorKind::IncompatibleFormat,
            incident_id: None,
            remedy: Some(remedy),
            cause: Some(cause),
            format_refusal: Some(refusal),
            capacity: None,
        }
    }

    /// The decoded identities of an unsupported-format refusal, when the
    /// refusal decided from a decoded marker.
    #[must_use]
    pub const fn format_refusal(&self) -> Option<crate::DurableFormatPreflightError> {
        self.format_refusal
    }

    /// The same refusal without its decoded identities, for a marker or fence
    /// beside a restore target rather than in the backup or archive it reads:
    /// such a refusal keeps its existing class (`ADR-0404` Amendment 1
    /// decision 3).
    #[must_use]
    pub const fn without_format_identities(mut self) -> Self {
        self.format_refusal = None;
        self
    }

    /// Returns the closed failure kind.
    #[must_use]
    pub const fn kind(&self) -> StorageErrorKind {
        self.kind
    }

    /// The operator remedy an incompatible-format refusal names, if any.
    #[must_use]
    pub const fn remedy(&self) -> Option<FormatRemedy> {
        self.remedy
    }

    /// Why an incompatible-format refusal was raised, if it names a cause.
    #[must_use]
    pub const fn format_cause(&self) -> Option<FormatRefusalCause> {
        self.cause
    }

    /// Returns the optional opaque incident identity.
    #[must_use]
    pub const fn incident_id(&self) -> Option<IncidentId> {
        self.incident_id
    }
}

impl fmt::Debug for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageError")
            .field("kind", &self.kind)
            .field("incident_id", &self.incident_id)
            .field("remedy", &self.remedy)
            .field("cause", &self.cause)
            .field("format_refusal", &self.format_refusal)
            .field("capacity", &self.capacity)
            .finish()
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.kind.safe_message())?;
        if let Some(refusal) = self.format_refusal {
            // The same line a refused daemon start prints (`RDB-FORMAT-0101`).
            write!(formatter, "; RDB-FORMAT-0101: {refusal}")?;
        } else if self.cause == Some(FormatRefusalCause::NotAStore) {
            // The same cause `storage preflight` names, never "another
            // release" for a file no release wrote.
            formatter.write_str(NOT_A_STORE_DIAGNOSTIC)?;
        } else if let Some(remedy) = self.remedy {
            write!(formatter, "; {}", remedy.safe_message())?;
        }
        if let Some(reason) = self.capacity {
            write!(formatter, "; capacity: {}", reason.as_str())?;
        }
        if let Some(incident_id) = self.incident_id {
            write!(formatter, " (incident {incident_id})")?;
        }
        Ok(())
    }
}

impl Error for StorageError {}

/// A safe failure to construct a bounded semantic storage value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageValueError {
    /// A supplied collection or byte document is empty when one item is required.
    Empty,
    /// A supplied count or encoded size exceeds its accepted bound.
    LimitExceeded,
    /// Items are not in the required canonical order.
    NonCanonicalOrder,
    /// The same semantic identity occurs more than once.
    Duplicate,
    /// Related identities, keys, plans, or records do not agree.
    IdentityMismatch,
    /// A value has an invalid closed tag, shape, or combination.
    InvalidShape,
    /// Checked byte accounting overflowed.
    SizeOverflow,
}

impl fmt::Display for StorageValueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Empty => "required storage value is empty",
            Self::LimitExceeded => "storage value exceeds a hard limit",
            Self::NonCanonicalOrder => "storage value is not canonically ordered",
            Self::Duplicate => "storage value contains a duplicate identity",
            Self::IdentityMismatch => "related storage identities do not match",
            Self::InvalidShape => "storage value has an invalid semantic shape",
            Self::SizeOverflow => "storage value size calculation overflowed",
        })
    }
}

impl Error for StorageValueError {}

impl From<CapabilityGrantError> for StorageValueError {
    fn from(error: CapabilityGrantError) -> Self {
        match error {
            CapabilityGrantError::Empty => Self::Empty,
            CapabilityGrantError::LimitExceeded => Self::LimitExceeded,
            CapabilityGrantError::Duplicate => Self::Duplicate,
            CapabilityGrantError::InvalidShape => Self::InvalidShape,
            CapabilityGrantError::SizeOverflow => Self::SizeOverflow,
        }
    }
}

pub(crate) const fn canonical_codec_storage_error(
    error: &CanonicalCodecError,
) -> StorageValueError {
    match error {
        CanonicalCodecError::DocumentTooLarge { .. } => StorageValueError::LimitExceeded,
        CanonicalCodecError::StringTooLarge { .. }
        | CanonicalCodecError::BytesTooLarge { .. }
        | CanonicalCodecError::TooManyEntries { .. }
        | CanonicalCodecError::NestingTooDeep { .. }
        | CanonicalCodecError::UnsupportedVersion { .. }
        | CanonicalCodecError::UnknownTag { .. }
        | CanonicalCodecError::InvalidBoolean { .. }
        | CanonicalCodecError::InvalidDecimal
        | CanonicalCodecError::InvalidCurrency
        | CanonicalCodecError::InvalidTimestamp
        | CanonicalCodecError::InvalidUtf8
        | CanonicalCodecError::NonCanonicalRecordOrder
        | CanonicalCodecError::ZeroEnumTypeId
        | CanonicalCodecError::ZeroEnumVariantId
        | CanonicalCodecError::ZeroFieldId
        | CanonicalCodecError::UnexpectedEnd
        | CanonicalCodecError::TrailingBytes { .. }
        | CanonicalCodecError::VectorDimensionOutOfRange { .. }
        | CanonicalCodecError::NonCanonicalVectorComponent { .. } => {
            StorageValueError::InvalidShape
        }
    }
}
