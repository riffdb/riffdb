//! Crate-private source maintenance at the existing drained writer barrier.
//! No public exports, application mutation, callback or bootstrap-release permit.
#![cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "WP-772 proves the internal substrate; WP-746 owns activation through authorized replication composition"
    )
)]

use super::*;
use crate::changelog_v3_activation::{HISTORY, SOURCE_HOLDS};
use crate::changelog_v3_write::{PreparedHistoryAdvance, value_error};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3,
    ChangelogAttributionV3 as Source, ChangelogCursorErrorV3 as Refusal,
    ChangelogHistoryStateV3 as History, FollowerRegistrationPhaseV1 as Phase,
    MAX_REPLICATION_SOURCE_HOLDS_V1, ReplicationSourceHoldKindV1 as Kind,
    ReplicationSourceHoldStateV1 as State, ReplicationSourceHoldV1 as Hold,
    proto_codec::{
        decode_replication_source_hold, decode_replication_source_hold_v1,
        encode_replication_source_hold_v1, encode_replication_source_hold_v2,
    },
};

#[path = "changelog_source_control_transaction.rs"]
pub(crate) mod transaction;
use transaction::Barrier;
pub(crate) use transaction::{AcknowledgementPublication, ControlWrite};
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) use transaction::{drained_for_validation, finish_source_publication_from_checked_root};

impl SharedRedb {
    pub(crate) fn drained_for_validation(&self) -> Result<bool, StorageError> {
        transaction::drained_for_validation(self)
    }
}
#[path = "changelog_source_prefix_refresh.rs"]
mod prefix_refresh;
pub(crate) use prefix_refresh::{PendingPrefixRefresh, PrefixRefreshPublication};
#[path = "changelog_source_accounting.rs"]
mod accounting;
#[path = "changelog_source_accounting_holds.rs"]
mod accounting_holds;
#[path = "replication_administration_write.rs"]
mod administration;
#[path = "changelog_bootstrap_attachment.rs"]
mod bootstrap_attachment;
#[path = "changelog_bootstrap_custody.rs"]
mod bootstrap_custody;
#[path = "changelog_source_checkpoint_license.rs"]
mod checkpoint_license;
#[path = "changelog_source_control_checkpointed_online.rs"]
mod checkpointed_online;
#[path = "changelog_source_eligible_bytes.rs"]
mod eligible_bytes;
#[path = "epoch_step_write.rs"]
pub(crate) mod epoch_step;
#[path = "changelog_follower_acknowledgement.rs"]
mod follower_acknowledgement;
#[path = "checkpoint_hold_advance.rs"]
pub(crate) mod hold_advance;
#[path = "changelog_source_control_journaled.rs"]
mod journaled;
#[path = "changelog_source_pacing.rs"]
mod pacing;
#[path = "primary_fence_control.rs"]
mod primary_fence;
#[path = "changelog_registered_ack.rs"]
mod registered_ack;
#[path = "replication_registration_maintenance.rs"]
mod registration_maintenance;
#[path = "changelog_source_control_retention.rs"]
mod retention;

/// The source-control owner's offer slots for follower hold advances under
/// the Standard profile (`ADR-0413` Amendment 2 decisions 2 and 4). An offer
/// writes nothing: the next transaction that materializes the published
/// journal suffix or closes the store carries it, at most once a second per
/// hold, after ADR-0296 decision 6's rechecks. It names only an attached
/// follower hold's id, lineage and acknowledged point; no caller chooses the
/// carrying transaction, its time or its point.
#[derive(Clone)]
pub struct RedbHoldAdvanceOffers(Arc<SharedRedb>);

impl RedbHoldAdvanceOffers {
    /// Whether the offer slot for `id` already caches the persisted hold bytes,
    /// so [`Self::offer`] runs purely in memory without opening a redb read.
    #[must_use]
    pub fn knows_prior(&self, id: riffdb_storage_api::ReplicationSourceHoldIdV1) -> bool {
        self.0.hold_advance_offers.knows_prior(id).unwrap_or(false)
    }

    /// Offers `id`'s persisted advance to `acknowledged`, replacing an untaken
    /// offer. `admit` runs under the slot lock and answers `None` while a
    /// cutover freeze is open; the admission it returns is held until the
    /// offer is withdrawn or the transaction that took it ends. Never waits
    /// for a writer. False when nothing was offered.
    pub fn offer(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: riffdb_storage_api::ChangelogHistoryPointV3,
        admit: impl FnOnce() -> Option<Option<Box<dyn Send + Sync>>>,
    ) -> Result<bool, StorageError> {
        if self.0.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.0.write_fenced.load(Ordering::Acquire) {
            return Err(self.0.fenced_write_refusal());
        }
        let offers = &self.0.hold_advance_offers;
        let prior = if offers.knows_prior(id)? {
            None
        } else {
            // Hold rows are written only by committed transactions, never
            // by a journal frame, so the checkpoint root holds the row.
            let root = self.0.capture_checkpoint_root()?;
            let table = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
            let key = Hold::storage_key_for(id, Kind::FollowerAcknowledgement);
            let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
                return Ok(false);
            };
            Some(row.value().to_vec())
        };
        offers.offer(id, lineage, acknowledged, prior, admit)
    }

    /// Withdraws every untaken offer and releases its admission (the cutover
    /// freeze, `ADR-0413` Amendment 2 decision 2), even after a panic
    /// poisoned the slot lock.
    pub fn withdraw(&self) {
        self.0.hold_advance_offers.withdraw();
    }

    /// Carrying commits that persisted an advance, and persisted advances.
    #[doc(hidden)]
    #[must_use]
    pub fn carried_counts(&self) -> (u64, u64) {
        self.0.hold_advance_offers.counts()
    }
}

#[derive(Clone, Copy)]
struct Observation {
    publication: u64,
    durable_epoch: u64,
    history: History,
}

/// Internal owner; inaccessible to application/library consumers. WP-746 owns
/// authorization and remote durability evidence before activating any caller.
/// There is no generic hold removal, bootstrap release or raw row editor.
pub(crate) struct ReplicationSourceControl {
    shared: Arc<SharedRedb>,
    observed: Option<Observation>,
    prepared_acknowledgement: Option<(Hold, Vec<u8>)>,
    pub(crate) acknowledgement_active: Option<Hold>,
    bootstrap_reader: Option<std::sync::Weak<()>>,
    /// Active projection source publication waiters awaiting a shared D25
    /// pacing turn, so background receipt validation yields the next slot
    /// instead of starving source publication (`ADR-0392`).
    source_publication_waiters: usize,
    // A storage primitive has no background scheduler. The graph and closed
    // acknowledgement custodian bind this shared scheduling policy once.
    source_pacing: Option<pacing::SourcePacing>,
    online_validation: Option<crate::changelog_v3_retained_validation::RetainedHistoryValidation>,
    online_independent_sequence: u64,
    online_license: Option<checkpoint_license::CheckpointLicense>,
    online_validation_phases: [u64; 4],
    online_admission_yields: [u64; 5],
    reclamation_observation: Option<[u64; 8]>,
    reclamation_yields: [u64; 3],
    source_admission_census: [u64; 8],
    source_pacing_excluded_wait_us: u64,
    eligible_bytes: eligible_bytes::Observer,
    accounting: accounting::ReadOnlyAccounting,
}

impl RedbOperationalPorts {
    /// A retained artifact handle is not permission to continue after retirement
    /// or custody loss. Outbound bytes use one current, completely validated pin.
    pub(crate) fn validate_bootstrap_custody(&self, bootstrap: Hold) -> Result<(), StorageError> {
        if self.shared.mutation_gate.source_admission_retired()?
            || self.shared.write_fenced.load(Ordering::Acquire)
            || self.shared.is_follower_mode()
        {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let root = self.shared.capture_checkpoint_root()?;
        let history = crate::changelog_v3_roots::validate_retained_history(&root)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        bootstrap_custody::validate_hold(
            &crate::source_validation_pin::ValidationSource::Checkpoint(root),
            history,
            bootstrap,
        )
    }

    /// Bounded source-only custody probe. Cleanup already owns the artifact's
    /// actual engine exclusion, so its registration cannot race this read.
    pub(crate) fn bootstrap_id_is_held(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        self.bootstrap_id_has_custody(id, true)
    }

    /// A pending registration permits its first artifact, but cannot authorize
    /// replacement of any existing bootstrap, attached follower or archive hold.
    pub(crate) fn bootstrap_id_blocks_new_artifact(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        self.bootstrap_id_has_custody(id, false)
    }

    #[doc(hidden)]
    /// Whether the source holds a follower registration row for `id`, in
    /// whatever phase, read without writing on the published history. A
    /// member's stream whose hold has none is no member's yet (`ADR-0410`
    /// Amendment 3 decision 6, `CPC-024`): the caller refuses it before
    /// anything is written, so the registration that follows still permits
    /// its bootstrap. A legacy hold is no registration either.
    pub fn replication_follower_registered_v3(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let source = self.shared.capture_source_validation_pin()?;
        let table = source.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let key = Hold::storage_key_for(id, Kind::FollowerAcknowledgement);
        let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
            return Ok(false);
        };
        let state = *decode_replication_source_hold(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        Ok(matches!(state, State::Registered(_)))
    }

    #[doc(hidden)]
    /// Validates a follower's open without writing. Every `Follower`-phase
    /// open is checked this way before its stream is returned, and its point
    /// is then applied as the stream's first acknowledgement (`ADR-0416`
    /// decision 2); during a cutover proposal hold rows do not advance, so
    /// that acknowledgement is this validation too (`ADR-0380` decision 8).
    /// `true` only for the attached registered follower hold that `lineage`
    /// names under `registered_ack::names_registered_lineage` (the hold's
    /// lineage, an earlier epoch of it, or a later one past epoch steps, as
    /// for the acknowledgement it precedes), at or past its stored fence. `false` only for a
    /// registration awaiting bootstrap whose acknowledgement at `acknowledged`
    /// would be a delta switchover attach on the current history, checked
    /// read-only on the published history (checkpoint root plus journal
    /// suffix) as the acknowledgement is: that acknowledgement, applied on the
    /// stream, attaches it. Every other hold is an invalid position: an
    /// absent or retired hold, a registration no acknowledgement attaches, a
    /// lineage of another incarnation, or a point behind an attached
    /// hold's fence. The caller has already checked that `acknowledged` lies
    /// on the published history.
    pub fn validate_replication_follower_open_v3(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Result<bool, Refusal> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        }
        // The published history, checkpoint root plus journal suffix, that
        // the open's acknowledgement is judged on: a point the source has
        // only journaled is on it.
        let source = self.shared.capture_source_validation_pin()?;
        let table = source.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let key = Hold::storage_key_for(id, Kind::FollowerAcknowledgement);
        let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
            return Err(Refusal::InvalidPosition);
        };
        let state = *decode_replication_source_hold(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        drop(row);
        drop(table);
        let hold = match state {
            State::Legacy(hold) => hold,
            State::Registered(policy) => match policy.phase() {
                Phase::Attached => policy.hold(),
                Phase::AwaitingBootstrap => {
                    let history = source
                        .history()?
                        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                    let attaching =
                        Hold::new(id, Kind::FollowerAcknowledgement, lineage, acknowledged);
                    return if registered_ack::permits_delta_switchover_attach(
                        policy, attaching, history,
                    ) {
                        Ok(false)
                    } else {
                        Err(Refusal::InvalidPosition)
                    };
                }
                Phase::Retired => return Err(Refusal::InvalidPosition),
            },
        };
        // The acknowledged lineage is the hold's, an earlier epoch of it, or
        // a later one past epoch steps (ADR-0403 decision 6).
        if hold.id() != id
            || hold.kind() != Kind::FollowerAcknowledgement
            || !registered_ack::names_registered_lineage(hold.lineage(), lineage)
            || acknowledged.sequence() < hold.fence().sequence()
        {
            return Err(Refusal::InvalidPosition);
        }
        Ok(true)
    }

    /// The follower hold advances this store carries in transactions that
    /// already materialize its journal or close it (`ADR-0413` Amendment 2):
    /// `Some` under the Standard profile, `None` under Hardened, which keeps
    /// no journal suffix and persists through its own control transaction.
    #[must_use]
    pub fn replication_hold_advance_offers_v3(&self) -> Option<RedbHoldAdvanceOffers> {
        (self.shared.application_commit_profile == RedbCommitProfile::Standard)
            .then(|| RedbHoldAdvanceOffers(Arc::clone(&self.shared)))
    }

    /// Starts one background checkpoint of the published journal suffix now,
    /// through the real asynchronous materializer, and returns without
    /// waiting for it, so a test can hold it at its checkpoint schedule's
    /// points (`ADR-0413` Amendment 2 decision 10).
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn start_background_checkpoint_for_test(&self) -> Result<(), StorageError> {
        let gate = self.shared.mutation_gate.acquire()?;
        self.shared.publish_pending_journal_prefix()?;
        self.shared.start_async_checkpoint_for_direct_write()?;
        drop(gate);
        Ok(())
    }

    #[doc(hidden)]
    pub fn is_replication_follower_already_acknowledged_v3(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Result<bool, StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(self.shared.fenced_write_refusal());
        }
        let root = self.shared.capture_checkpoint_root()?;
        let table = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let key = Hold::storage_key_for(id, Kind::FollowerAcknowledgement);
        let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
            return Ok(false);
        };
        let state = *decode_replication_source_hold(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        let (hold, active) = match state {
            State::Legacy(hold) => (hold, true),
            State::Registered(policy) => (policy.hold(), policy.phase() == Phase::Attached),
        };
        // An acknowledgement on an earlier epoch of the hold's lineage is a
        // point of this history the hold may already cover (ADR-0403
        // decision 6).
        if !(active
            && hold.id() == id
            && hold.kind() == Kind::FollowerAcknowledgement
            && registered_ack::names_registered_lineage(hold.lineage(), lineage))
        {
            return Ok(false);
        }
        if hold.fence() == acknowledged {
            return Ok(true);
        }
        // Prevent self-feeding hold-receipt churn across idle HA reconnects:
        // if the follower only advanced past `hold.fence()` across pure
        // `ReplicationSourceHold` receipts (zero application/admin frontier
        // movement), treat it as already durably acknowledged without minting
        // another hold receipt.
        let delta = acknowledged
            .sequence()
            .get()
            .saturating_sub(hold.fence().sequence().get());
        if acknowledged.sequence() <= hold.fence().sequence()
            || hold.fence().frontier() != acknowledged.frontier()
            || delta > 256
        {
            return Ok(false);
        }
        drop(row);
        drop(table);
        drop(root);
        let pin = self.published_changelog_snapshot_v3()?;
        let mut cursor = match pin.changelog_receipts_v3(lineage, hold.fence()) {
            Ok(cursor) => cursor,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        };
        let mut saw_acknowledged = false;
        while let Some(receipt) = match cursor.next_receipt() {
            Ok(receipt) => receipt,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        } {
            if receipt.attribution()
                != riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold
            {
                return Ok(false);
            }
            if receipt.binding().sequence == acknowledged.sequence() {
                saw_acknowledged = true;
                break;
            }
        }
        Ok(saw_acknowledged)
    }

    /// Whether `id` names an attached registration that has acknowledged a
    /// point past the history's anchor and holds no bootstrap: its bootstrap
    /// is refused as `bootstrap_not_permitted` (ADR-0410 Amendment 3
    /// decisions 2 and 6). The hold transaction checks it again.
    pub(crate) fn bootstrap_id_refuses_progressed(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        if self.shared.write_fenced.load(Ordering::Acquire) || self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let root = self.shared.capture_checkpoint_root()?;
        let history = crate::changelog_v3_roots::validate_retained_history(&root)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        let table = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let bootstrap = Hold::storage_key_for(id, Kind::Bootstrap);
        if table
            .get(bootstrap.as_slice())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Ok(false);
        }
        let key = Hold::storage_key_for(id, Kind::FollowerAcknowledgement);
        let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
            return Ok(false);
        };
        let state = *decode_replication_source_hold(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        Ok(matches!(state, State::Registered(policy)
            if registered_ack::refuses_bootstrap(policy, history)))
    }

    fn bootstrap_id_has_custody(
        &self,
        id: riffdb_storage_api::ReplicationSourceHoldIdV1,
        include_pending_registration: bool,
    ) -> Result<bool, StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(self.shared.fenced_write_refusal());
        }
        let root = self.shared.capture_checkpoint_root()?;
        // Excluding a retired policy can permit artifact cleanup. Prove the
        // original registration and exact release from this same pin first.
        let history = crate::changelog_v3_roots::validate_retained_history(&root)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        let table = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        for kind in [
            Kind::Bootstrap,
            Kind::FollowerAcknowledgement,
            Kind::ArchiveAcknowledgement,
        ] {
            let key = Hold::storage_key_for(id, kind);
            if let Some(row) = table.get(key.as_slice()).map_err(precommit_storage_error)? {
                let state = *decode_replication_source_hold(row.value())
                    .map_err(crate::error::codec_error)?
                    .value();
                let (hold, retired) = match state {
                    State::Legacy(hold) => (hold, false),
                    State::Registered(policy) => (policy.hold(), policy.phase() == Phase::Retired),
                };
                if hold.id() != id || hold.kind() != kind {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                // A pending registration, or an attached one still at the
                // anchor that a first bootstrap returns to pending (ADR-0410
                // Amendment 3), permits its first artifact.
                if retired
                    || (!include_pending_registration
                        && matches!(state, State::Registered(policy)
                            if policy.phase() == Phase::AwaitingBootstrap
                                || (policy.phase() == Phase::Attached
                                    && policy.hold().fence() == history.anchor())))
                {
                    continue;
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn shared_source_control(
        &self,
    ) -> Result<Arc<Mutex<ReplicationSourceControl>>, StorageError> {
        let mut owner = self
            .shared
            .source_control_owner
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(existing) = owner.upgrade() {
            return Ok(existing);
        }
        let control = Arc::new(Mutex::new(self.replication_source_control()));
        *owner = Arc::downgrade(&control);
        Ok(control)
    }

    /// A new handle loses only conservative observations, never durable holds.
    pub(crate) fn replication_source_control(&self) -> ReplicationSourceControl {
        ReplicationSourceControl {
            shared: Arc::clone(&self.shared),
            observed: None,
            prepared_acknowledgement: None,
            acknowledgement_active: None,
            bootstrap_reader: None,
            source_publication_waiters: 0,
            source_pacing: None,
            online_validation: None,
            online_independent_sequence: 0,
            online_license: None,
            online_validation_phases: [0; 4],
            online_admission_yields: [0; 5],
            reclamation_observation: None,
            reclamation_yields: [0; 3],
            source_admission_census: [0; 8],
            source_pacing_excluded_wait_us: 0,
            eligible_bytes: eligible_bytes::Observer::default(),
            accounting: accounting::ReadOnlyAccounting::default(),
        }
    }
}

impl ReplicationSourceControl {
    /// The store this control serves, for a wait taken with no lock held.
    pub(crate) fn shared_store(&self) -> Arc<SharedRedb> {
        Arc::clone(&self.shared)
    }

    pub(crate) fn source_pacing_excluded_wait_us(&self) -> u64 {
        self.source_pacing_excluded_wait_us
    }

    pub(crate) fn note_source_pacing_excluded_wait(&mut self, started: std::time::Instant) {
        let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.source_pacing_excluded_wait_us =
            self.source_pacing_excluded_wait_us.saturating_add(elapsed);
    }

    pub(crate) fn bind_source_scheduler(&mut self) {
        // Rebinding cannot reset charged rest or recover clock overflow.
        self.source_pacing.get_or_insert_with(Default::default);
    }

    #[cfg(feature = "test-fixtures")]
    pub(crate) fn source_scheduler_bound(&self) -> bool {
        self.source_pacing.is_some()
    }

    pub(crate) fn source_work_wait(&self) -> std::time::Duration {
        self.source_pacing
            .as_ref()
            .map_or(std::time::Duration::ZERO, |pacing| {
                pacing.wait(std::time::Instant::now())
            })
    }

    /// A ready candidate owns the single proof slot until admission, yield or
    /// cancellation. Background work cannot overwrite it or renew its rest
    /// between preparation and the existing ordered writer turn.
    pub(crate) fn source_background_work_ready(&self) -> bool {
        self.prepared_acknowledgement.is_none()
            && !self.bootstrap_read_active()
            && self.source_publication_waiters == 0
            && self.source_work_wait().is_zero()
    }

    pub(crate) fn enter_source_publication_wait(&mut self) {
        self.source_publication_waiters = self.source_publication_waiters.saturating_add(1);
    }

    pub(crate) fn leave_source_publication_wait(&mut self) {
        self.source_publication_waiters = self.source_publication_waiters.saturating_sub(1);
    }

    pub(crate) fn charge_source_work(&mut self, started: std::time::Instant) {
        self.charge_source_work_excluding_wait(started, 0);
    }

    pub(crate) fn charge_source_work_duration(&mut self, work: std::time::Duration) {
        if let Some(pacing) = self.source_pacing.as_mut() {
            pacing.charge(std::time::Instant::now(), work);
        }
    }

    pub(crate) fn charge_source_work_excluding_wait(
        &mut self,
        started: std::time::Instant,
        wait_us: u64,
    ) {
        if let Some(pacing) = self.source_pacing.as_mut() {
            let now = std::time::Instant::now();
            let elapsed = now
                .saturating_duration_since(started)
                .saturating_sub(std::time::Duration::from_micros(wait_us));
            pacing.charge(now, elapsed);
        }
    }

    /// Whether a follower acknowledgement is on the release path: its proof
    /// is complete and only checked continuation remains, or it is already
    /// prepared for its writer turn. Such work is neither delayed by nor
    /// charged to source maintenance pacing (ADR-0296 Amendment 1); initial
    /// proof validation stays paced.
    pub(crate) fn acknowledgement_is_foreground(&self) -> bool {
        self.prepared_acknowledgement.is_some()
            || self.online_validation.as_ref().is_some_and(
                crate::changelog_v3_retained_validation::RetainedHistoryValidation::is_complete,
            )
    }

    /// A read-only capture is independent of the mutation-proof rest clock.
    /// Prepared acknowledgement and bootstrap owners retain their existing slot.
    pub(crate) fn source_accounting_ready(&self) -> Result<bool, StorageError> {
        if self.shared.mutation_gate.source_admission_retired()?
            || self.prepared_acknowledgement.is_some()
            || self.bootstrap_read_active()
            || self.shared.write_fenced.load(Ordering::Acquire)
            || self.shared.is_follower_mode()
        {
            return Ok(false);
        }
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        Ok(epoch != u64::MAX
            && self.accounting.ready(
                &self.shared,
                &self.eligible_bytes,
                epoch,
                std::time::Instant::now(),
            ))
    }

    /// Capture only; existing pages are advanced separately with cancellation
    /// between bounded pages. This acquires no writer and never charges rest.
    pub(crate) fn tick_source_accounting(&mut self) -> Result<(), StorageError> {
        self.rebase_carried_hold_advance()?;
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        self.accounting.check_qualification(epoch);
        self.eligible_bytes.check_qualification(epoch);
        if self.accounting.has_pin()
            || self.eligible_bytes.pending()
            || !self.source_accounting_ready()?
        {
            return Ok(());
        }
        if let Some(walk) = self.online_validation.as_mut() {
            walk.release_completed_pin();
        }
        let captured = std::time::Instant::now();
        let source = self.shared.capture_source_validation_pin()?;
        self.accounting
            .capture(source, &self.shared, epoch, captured)?;
        let current = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        if current != epoch {
            self.accounting.check_qualification(current);
        }
        Ok(())
    }

    /// Executes one bounded D10 source maintenance step (`Copying -> Aborting -> Removed`
    /// for an interrupted/crashed candidate, or `Superseded -> Collecting -> Removed`
    /// for an unpinned superseded object), committing through the authoritative V3
    /// changelog transaction path (`ADR-0324` D10, `ADR-0392` D4) under D25 pacing.
    #[cfg(feature = "projection-source-driver")]
    pub(crate) fn step_d10_source_maintenance(
        &mut self,
        ports: &RedbOperationalPorts,
    ) -> Result<crate::SourceD10StepOutcome, StorageError> {
        use redb::{ReadableTable, TableDefinition};
        use riffdb_storage_api::proto_codec::{
            ProjectionSourceRecordDecodeErrorV1, decode_projection_source_object_admitted_v1,
            encode_projection_source_object_admitted_v1,
        };
        use riffdb_storage_api::{
            AuthoritativeMutationV3, AuthoritativeNamespaceV3 as N3,
            MAX_PROJECTION_SOURCE_STEP_BYTES, MAX_PROJECTION_SOURCE_STEP_ROWS,
            ProjectionSourceLifecycleV1 as Life,
        };
        use std::ops::Deref as _;

        if self.shared.is_follower_mode() || self.shared.write_fenced.load(Ordering::Acquire) {
            return Ok(crate::SourceD10StepOutcome::Idle);
        }
        let budget = self.shared.database.source_working_budget();
        let candidates = {
            let root = self.shared.capture_checkpoint_root()?;
            crate::source_reader::scan_collectible_or_aborted_objects(root.deref(), budget, 64)?
        };
        if candidates.is_empty() {
            return Ok(crate::SourceD10StepOutcome::Idle);
        }
        let live_bases = {
            let derived = ports.begin_derived_read()?;
            crate::source_reader::live_derived_base_locators(&derived.transaction, budget)?
        };
        // Pick an interrupted Copying/Aborting candidate first (to unblock new
        // publications after a crash), otherwise an unpinned Superseded/Collecting object.
        let target = candidates
            .iter()
            .find(|obj| matches!(obj.lifecycle(), Life::Copying | Life::Aborting))
            .or_else(|| {
                candidates.iter().find(|obj| {
                    let loc = obj.descriptor().reference().locator();
                    matches!(obj.lifecycle(), Life::Superseded | Life::Collecting)
                        && !self.shared.source_pins.is_object_pinned(loc)
                        && !live_bases.contains(&loc)
                })
            });
        let Some(target) = target.cloned() else {
            return Ok(crate::SourceD10StepOutcome::Idle);
        };
        let pending_wait = self.source_work_wait();
        if !pending_wait.is_zero() {
            return Ok(crate::SourceD10StepOutcome::PacedWait(pending_wait));
        }
        // ADR-0420 decision 8: background D10 maintenance yields cleanly while
        // an asynchronous checkpoint or sealer publication is in flight instead
        // of parking `source_worker` across a checkpoint wait.
        if self.shared.source_checkpoint_publication_pending()? {
            return Ok(crate::SourceD10StepOutcome::PacedWait(
                std::time::Duration::from_millis(20),
            ));
        }
        let locator = target.descriptor().reference().locator();
        let started = std::time::Instant::now();
        let barrier = Barrier::acquire(Arc::clone(&self.shared))?;
        let usage_pub = self
            .shared
            .database
            .source_usage_domain()
            .begin_d10_maintenance_publication(
                locator,
                matches!(target.lifecycle(), Life::Copying | Life::Aborting),
            )?;
        // Re-check pins FIRST, then fail-closed live derived bases, under the
        // barrier before mutating. Seeders hold the pin until after `<db>.derived`
        // commits `BASES`, so checking pin before derived bases eliminates TOCTOU.
        if matches!(target.lifecycle(), Life::Superseded | Life::Collecting) {
            if self.shared.source_pins.is_object_pinned(locator) {
                drop(usage_pub);
                drop(barrier);
                return Ok(crate::SourceD10StepOutcome::Idle);
            }
            let derived = ports.begin_derived_read()?;
            let current_live_bases =
                crate::source_reader::live_derived_base_locators(&derived.transaction, budget)?;
            drop(derived);
            if current_live_bases.contains(&locator) {
                drop(usage_pub);
                drop(barrier);
                return Ok(crate::SourceD10StepOutcome::Idle);
            }
        }
        let objects_def: TableDefinition<&[u8], &[u8]> =
            TableDefinition::new(N3::ProjectionSourceObjects.table());
        let rows_def: TableDefinition<&[u8], &[u8]> =
            TableDefinition::new(N3::ProjectionSourceRows.table());
        let maint_def: TableDefinition<&[u8], &[u8]> =
            TableDefinition::new(N3::ProjectionSourceMaintenance.table());

        let obj_key = crate::source_keys::source_object_key(locator);
        let maint_key = crate::source_keys::source_maintenance_key(locator);
        let row_prefix = crate::source_keys::source_row_prefix(locator);

        let write = barrier.begin()?;
        let tx = write.transaction()?;
        let old_obj_bytes = {
            let objects = tx.open_table(objects_def).map_err(table_error)?;
            objects
                .get(obj_key.as_slice())
                .map_err(precommit_storage_error)?
                .map(|v| v.value().to_vec())
        };
        let Some(old_obj_bytes) = old_obj_bytes else {
            drop(write);
            drop(usage_pub);
            return Ok(crate::SourceD10StepOutcome::Idle);
        };
        // Decode the live object row under the barrier instead of trusting the
        // pre-barrier snapshot.
        let current_obj = decode_projection_source_object_admitted_v1(&old_obj_bytes, budget)
            .map_err(|error| match error {
                ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
                    storage_error(StorageErrorKind::Unavailable)
                }
                ProjectionSourceRecordDecodeErrorV1::Codec(error) => {
                    crate::error::codec_error(error)
                }
            })?
            .into_parts()
            .0;
        let current_obj = (*current_obj).clone();
        if current_obj.descriptor().reference().locator() != locator
            || current_obj.lifecycle() != target.lifecycle()
        {
            drop(write);
            drop(usage_pub);
            return Ok(crate::SourceD10StepOutcome::Idle);
        }
        let old_maint_bytes = if matches!(current_obj.lifecycle(), Life::Copying | Life::Aborting) {
            let maint = tx.open_table(maint_def).map_err(table_error)?;
            maint
                .get(maint_key.as_slice())
                .map_err(precommit_storage_error)?
                .map(|v| v.value().to_vec())
        } else {
            None
        };
        // Collect up to 128 rows / 4 MiB under `row_prefix` to delete in this step.
        let mut to_delete: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut deleted_bytes = 0_u64;
        let mut has_more_rows = false;
        {
            let rows = tx.open_table(rows_def).map_err(table_error)?;
            let mut range = rows
                .range(row_prefix.as_slice()..)
                .map_err(precommit_storage_error)?;
            for entry in &mut range {
                let (k, v) = entry.map_err(precommit_storage_error)?;
                if !k.value().starts_with(&row_prefix) {
                    break;
                }
                let kv_len = (k.value().len() as u64).saturating_add(v.value().len() as u64);
                if !to_delete.is_empty()
                    && (to_delete.len() >= usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS)
                        || deleted_bytes.saturating_add(kv_len) > MAX_PROJECTION_SOURCE_STEP_BYTES)
                {
                    has_more_rows = true;
                    break;
                }
                deleted_bytes = deleted_bytes.saturating_add(kv_len);
                to_delete.push((k.value().to_vec(), v.value().to_vec()));
            }
        }
        let next_lifecycle = match (current_obj.lifecycle(), has_more_rows) {
            (Life::Copying | Life::Aborting, true) => Life::Aborting,
            (Life::Copying | Life::Aborting, false) => Life::Removed,
            (Life::Superseded | Life::Collecting, true) => Life::Collecting,
            (Life::Superseded | Life::Collecting, false) => Life::Removed,
            _ => {
                drop(write);
                drop(usage_pub);
                return Ok(crate::SourceD10StepOutcome::Idle);
            }
        };
        let next_obj = if next_lifecycle == current_obj.lifecycle() {
            current_obj.clone()
        } else if current_obj.lifecycle() == Life::Copying && next_lifecycle == Life::Removed {
            current_obj
                .transition(Life::Aborting)
                .and_then(|o| o.transition(Life::Removed))
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
        } else if current_obj.lifecycle() == Life::Superseded && next_lifecycle == Life::Removed {
            current_obj
                .transition(Life::Collecting)
                .and_then(|o| o.transition(Life::Removed))
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
        } else {
            current_obj
                .transition(next_lifecycle)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
        };
        let next_obj_bytes = encode_projection_source_object_admitted_v1(&next_obj, budget)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;

        let mut mutations = Vec::with_capacity(to_delete.len() + 2);
        for (k, v) in &to_delete {
            mutations.push(
                AuthoritativeMutationV3::delete_matching(
                    N3::ProjectionSourceRows,
                    k.as_slice(),
                    v.as_slice(),
                )
                .map_err(value_error)?,
            );
        }
        let delete_object = next_lifecycle == Life::Removed;
        if delete_object {
            mutations.push(
                AuthoritativeMutationV3::delete_matching(
                    N3::ProjectionSourceObjects,
                    obj_key.as_slice(),
                    old_obj_bytes.as_slice(),
                )
                .map_err(value_error)?,
            );
        } else if next_obj_bytes.as_bytes() != old_obj_bytes.as_slice() {
            mutations.push(
                AuthoritativeMutationV3::replace(
                    N3::ProjectionSourceObjects,
                    obj_key.as_slice(),
                    old_obj_bytes.as_slice(),
                    next_obj_bytes.as_bytes(),
                )
                .map_err(value_error)?,
            );
        }
        let remove_maint = next_lifecycle == Life::Removed && old_maint_bytes.is_some();
        if remove_maint && let Some(old_m) = old_maint_bytes {
            mutations.push(
                AuthoritativeMutationV3::delete_matching(
                    N3::ProjectionSourceMaintenance,
                    maint_key.as_slice(),
                    old_m.as_slice(),
                )
                .map_err(value_error)?,
            );
        }
        if mutations.is_empty() {
            drop(write);
            drop(usage_pub);
            return Ok(crate::SourceD10StepOutcome::Idle);
        }
        let (sequence, _) = write
            .history()
            .expected_allocator()
            .allocate_one()
            .map_err(value_error)?;
        let receipt_tx = AuthoritativeTransactionV3::new_for_catalog(
            AuthoritativeTransactionBindingV3 {
                database_id: write.history().lineage().database_id(),
                history_incarnation: write.history().lineage().history_incarnation(),
                predecessor: Some(write.history().tail().sequence()),
                sequence,
                predecessor_frontier: write.history().tail().frontier(),
                covered_frontier: write.history().tail().frontier(),
                prior_history_hash: write.history().tail().history_hash(),
            },
            Source::ProjectionSourceMaintenance,
            mutations,
            write.history().lineage().catalog_digest(),
        )
        .map_err(value_error)?;
        let prepared_advance = PreparedHistoryAdvance::prepare(tx, &receipt_tx)?;
        {
            let mut rows = tx.open_table(rows_def).map_err(table_error)?;
            for (k, _) in &to_delete {
                let _ = rows.remove(k.as_slice()).map_err(precommit_storage_error)?;
            }
        }
        {
            let mut objects = tx.open_table(objects_def).map_err(table_error)?;
            if delete_object {
                let _ = objects
                    .remove(obj_key.as_slice())
                    .map_err(precommit_storage_error)?;
            } else {
                let _ = objects
                    .insert(obj_key.as_slice(), next_obj_bytes.as_bytes())
                    .map_err(precommit_storage_error)?;
            }
        }
        if remove_maint {
            let mut maint = tx.open_table(maint_def).map_err(table_error)?;
            let _ = maint
                .remove(maint_key.as_slice())
                .map_err(precommit_storage_error)?;
        }
        prepared_advance.stage(tx)?;
        write.validate()?;
        write.commit()?;
        drop(usage_pub);
        self.charge_source_work(started);
        Ok(crate::SourceD10StepOutcome::Applied {
            rest: self.source_work_wait(),
        })
    }

    /// Exact registration retries allocate no receipt; replacement is refused.
    pub(crate) fn register(&mut self, hold: Hold) -> Result<bool, Refusal> {
        self.change_hold(hold, false)
    }

    /// The internal caller owns remote durable-ack evidence. Bootstrap is fixed.
    pub(crate) fn advance_acknowledgement(&mut self, hold: Hold) -> Result<bool, Refusal> {
        if hold.kind() == Kind::Bootstrap {
            return Err(Refusal::InvalidPosition);
        }
        self.change_hold(hold, true)
    }

    fn change_hold(&mut self, hold: Hold, advancing: bool) -> Result<bool, Refusal> {
        let barrier = Barrier::acquire(Arc::clone(&self.shared))?;
        // Reuse the sole exact-position checker (including hash validation) on the already drained pin.
        drop(crate::changelog_v3_cursor::open_exact(
            &RedbReadAccess::Durable(barrier.root.clone()),
            hold.lineage(),
            hold.fence(),
        )?);
        let table = barrier.root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let prior = table
            .get(hold.storage_key().as_slice())
            .map_err(precommit_storage_error)?
            .map(|row| {
                decode_replication_source_hold(row.value())
                    .map(|decoded| *decoded.value())
                    .map_err(crate::error::codec_error)
            })
            .transpose()?;
        let mut is_delta_switchover_attach = false;
        let (prior, policy) = match prior {
            None => (None, None),
            Some(State::Legacy(hold)) => (Some(hold), None),
            Some(State::Registered(policy)) => {
                is_delta_switchover_attach = advancing
                    && registered_ack::permits_delta_switchover_attach(
                        policy,
                        hold,
                        barrier.observation().history,
                    );
                // Neither a legacy registration retry nor an equal ack may
                // bypass the registered lifecycle or downgrade its policy.
                if !advancing || (policy.phase() != Phase::Attached && !is_delta_switchover_attach)
                {
                    return Err(Refusal::InvalidPosition);
                }
                (Some(policy.hold()), Some(policy))
            }
        };
        // An attached registration still at the anchor returns to awaiting
        // bootstrap in this transaction (ADR-0410 Amendment 3 decision 3).
        let mut returned: Option<riffdb_storage_api::ReplicationSourceHoldV2> = None;
        if hold.kind() == Kind::Bootstrap {
            let key = Hold::storage_key_for(hold.id(), Kind::FollowerAcknowledgement);
            let follower = table
                .get(key.as_slice())
                .map_err(precommit_storage_error)?
                .map(|row| {
                    decode_replication_source_hold(row.value())
                        .map(|decoded| *decoded.value())
                        .map_err(crate::error::codec_error)
                })
                .transpose()?;
            let history = barrier.observation().history;
            match follower {
                // One bootstrap hold per hold id: only a first begin returns
                // an attached registration; a resume finds it awaiting.
                Some(State::Registered(policy))
                    if prior.is_none()
                        && registered_ack::returns_to_bootstrap(policy, hold, history) =>
                {
                    let awaiting =
                        registered_ack::awaiting_bootstrap(policy).map_err(value_error)?;
                    if !registered_ack::permits_bootstrap(awaiting, hold) {
                        return Err(Refusal::InvalidPosition);
                    }
                    returned = Some(awaiting);
                }
                Some(State::Registered(policy))
                    if registered_ack::refuses_bootstrap(policy, history) =>
                {
                    return Err(Refusal::BootstrapNotPermitted);
                }
                Some(State::Registered(policy)) => {
                    // Check even an equal job retry: retirement must never
                    // renew custody or expose an old artifact under this ID.
                    if !registered_ack::permits_bootstrap(policy, hold) {
                        return Err(Refusal::InvalidPosition);
                    }
                }
                Some(State::Legacy(_)) if prior.is_none() => {
                    return Err(Refusal::InvalidPosition);
                }
                _ => {}
            }
        }
        if prior == Some(hold) && !is_delta_switchover_attach {
            return Ok(false);
        }
        match (advancing, prior) {
            (false, None) => {
                if table.len().map_err(precommit_storage_error)? >= MAX_REPLICATION_SOURCE_HOLDS_V1
                {
                    return Err(storage_error(StorageErrorKind::LimitExceeded).into());
                }
            }
            (true, Some(prior))
                if is_delta_switchover_attach
                    || prior.fence().sequence() < hold.fence().sequence() => {}
            _ => return Err(Refusal::InvalidPosition),
        }
        drop(table);
        let encoded = if let Some(policy) = policy {
            let successor = registered_ack::advance(policy, hold, barrier.observation().history)
                .map_err(value_error)?;
            encode_replication_source_hold_v2(successor).map_err(crate::error::codec_error)?
        } else {
            encode_replication_source_hold_v1(hold).map_err(crate::error::codec_error)?
        };
        let write = barrier.begin()?;
        // Exhaustion and complete preflight precede the first mutation.
        let (receipt, successor) = prepare_control_receipt(
            write.transaction()?,
            write.history(),
            Source::ReplicationSourceHold,
        )?;
        write
            .transaction()?
            .open_table(SOURCE_HOLDS)
            .map_err(table_error)?
            .insert(hold.storage_key().as_slice(), encoded.as_bytes())
            .map_err(precommit_storage_error)?;
        if let Some(awaiting) = returned {
            let rewritten =
                encode_replication_source_hold_v2(awaiting).map_err(crate::error::codec_error)?;
            write
                .transaction()?
                .open_table(SOURCE_HOLDS)
                .map_err(table_error)?
                .insert(
                    awaiting.hold().storage_key().as_slice(),
                    rewritten.as_bytes(),
                )
                .map_err(precommit_storage_error)?;
            crash_edge("hold-returned-to-bootstrap");
        }
        crash_edge("hold-staged");
        receipt.stage(write.transaction()?)?;
        write.validate()?;
        crash_edge("hold-receipted");
        write.commit()?;
        crash_edge("hold-committed");
        #[cfg(feature = "test-fixtures")]
        if advancing {
            transaction::hold_evidence::record(
                successor.tail().sequence().get(),
                hold.fence().sequence().get(),
            );
        }
        #[cfg(not(feature = "test-fixtures"))]
        let _ = successor;
        Ok(true)
    }

    /// Deletes at most 256 receipts, strictly below the prior observed durable
    /// checkpoint AND all consumer fences, only after a later durable checkpoint.
    /// A first/same-root observation or a no-op creates no control transaction.
    pub(crate) fn reclaim_history(&mut self) -> Result<bool, Refusal> {
        self.reclamation_observation = None;
        self.reclamation_yields = [0; 3];
        // The offline owner deliberately reconstructs the complete current
        // proof. A retained online candidate cannot authorize its publication.
        self.retire_online_validation();
        let barrier = Barrier::acquire(Arc::clone(&self.shared))?;
        self.reclaim_at_barrier(barrier, false)
    }

    /// One bounded validation page, followed only at exact end by a
    /// bounded FIFO, drained-root admission. Returns actual removed receipts
    /// and gate-held time; the caller applies the existing maintenance pacing.
    pub(crate) fn reclaim_history_online(&mut self) -> Result<(u64, u64), StorageError> {
        self.source_pacing_excluded_wait_us = 0;
        self.rebase_carried_hold_advance()?;
        self.eligible_bytes.check_qualification(
            self.shared
                .source_continuation_epoch
                .load(Ordering::Acquire),
        );
        let eligible_started = std::time::Instant::now();
        let eligible_result = self
            .eligible_bytes
            .advance(eligible_started, &self.shared.evidence);
        self.note_source_pacing_excluded_wait(eligible_started);
        if let Err(error) = eligible_result {
            self.retire_online_validation();
            return Err(error);
        }
        self.reclamation_observation = None;
        self.reclamation_yields = [0; 3];
        self.online_validation_phases = [0; 4];
        self.online_admission_yields = [0; 5];
        if let Some(walk) = self.online_validation.as_mut() {
            walk.clear_step_rows();
        }
        self.source_admission_census = [0; 8];
        let before = match self.shared.mutation_gate.source_census() {
            Ok(sample) => sample,
            Err(error) => {
                self.online_validation = None;
                self.online_license = None;
                return Err(error);
            }
        };
        let result = self.reclaim_history_online_step();
        let after = match self.shared.mutation_gate.source_census() {
            Ok(sample) => sample,
            Err(error) => {
                self.online_validation = None;
                self.online_license = None;
                return Err(error);
            }
        };
        self.source_admission_census = std::array::from_fn(|index| {
            if after[index] == u64::MAX {
                u64::MAX
            } else {
                after[index].saturating_sub(before[index])
            }
        });
        if let Some(walk) = self.online_validation.as_ref() {
            let [initial, continued] = walk.step_rows();
            self.online_validation_phases[0] = initial;
            self.online_validation_phases[1] = continued;
        }
        if result.is_err() {
            self.retire_online_validation();
        } else if let Some(walk) = self.online_validation.as_mut() {
            walk.release_completed_pin();
        }
        result.map(|removed| (removed, self.source_admission_census[6]))
    }

    fn reclaim_history_online_step(&mut self) -> Result<u64, StorageError> {
        if self.shared.application_commit_profile == RedbCommitProfile::Standard
            && riffdb_storage_api::DURABILITY_JOURNAL_FRAME_VERSION >= 5
        {
            return self.reclaim_history_journaled_online_step();
        }
        let refresh_started = std::time::Instant::now();
        let refresh_result = self.refresh_qualified_source_byte_prefix(
            self.shared
                .source_continuation_epoch
                .load(Ordering::Acquire),
        );
        self.note_source_pacing_excluded_wait(refresh_started);
        refresh_result?;
        use crate::changelog_v3_retained_validation::RetainedHistoryValidation;
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        if self
            .online_validation
            .as_ref()
            .is_some_and(|walk| !walk.qualifies(epoch))
        {
            self.online_validation = None;
            self.online_license = None;
            self.online_validation_phases[2] = 1;
        }
        // A completed ancestor may lag an already installed checkpoint even
        // when the newer active suffix cannot admit a drained source turn.
        // Continue its qualified proof outside the writer before admission;
        // leave incomplete candidates on their original pin until exact end.
        if let Some(walk) = self.online_validation.as_mut() {
            let publication = self.shared.durable_root_publication.load(Ordering::Acquire);
            if walk.is_complete()
                && publication.is_multiple_of(2)
                && publication != walk.root_identity()
            {
                walk.release_completed_pin();
                let root = self.shared.capture_checkpoint_root()?;
                let epoch = self
                    .shared
                    .source_continuation_epoch
                    .load(Ordering::Acquire);
                if !walk.continue_on(root, epoch)? {
                    self.online_validation = None;
                    self.online_license = None;
                    self.online_validation_phases[2] = 1;
                    return Ok(0);
                }
            }
        }
        if self.online_validation.is_none() {
            let (root, qualification) =
                match Barrier::try_validation_capture_observed(&self.shared)? {
                    transaction::AdmissionAttempt::Admitted(captured) => captured,
                    transaction::AdmissionAttempt::Yielded(reason) => {
                        self.online_validation_phases[3] = 1;
                        self.online_admission_yields[reason.index()] = 1;
                        return Ok(0);
                    }
                };
            self.online_validation = RetainedHistoryValidation::new(root)?;
            if let Some(walk) = self.online_validation.as_mut() {
                walk.bind_qualification(qualification);
            }
            // A capture is one source turn. Return its actual residence to the
            // owner for rest before requesting any subsequent admission.
            return Ok(0);
        }
        let Some(walk) = self.online_validation.as_mut() else {
            return Ok(0);
        };
        if !walk.is_complete()
            && !walk.advance(
                riffdb_storage_api::EvidencePageLimit::new(256)
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
            )?
        {
            return Ok(0);
        }
        if self.accounting.has_pin() {
            return Ok(0);
        }
        crash_edge("continuation-qualified");
        let admission = Barrier::try_from_continuation_observed(Arc::clone(&self.shared), walk);
        let barrier = match admission {
            Ok(transaction::AdmissionAttempt::Admitted(barrier)) => barrier,
            Ok(transaction::AdmissionAttempt::Yielded(reason)) => {
                self.online_validation_phases[3] = 1;
                self.online_admission_yields[reason.index()] = 1;
                return Ok(0);
            }
            Err(error) => {
                self.online_validation = None;
                self.online_license = None;
                return Err(error);
            }
        };
        self.reclaim_checkpointed_online(barrier)
    }

    pub(crate) fn source_admission_census(&self) -> [u64; 8] {
        self.source_admission_census
    }

    /// Advances only the already captured candidate. This cannot capture a
    /// root, request a writer turn, drain a journal or delete a receipt. Exact
    /// end leaves a certificate for the next ordinarily paced admission.
    #[cfg(test)]
    pub(crate) fn advance_validation_off_gate(&mut self) -> Result<[u64; 3], StorageError> {
        self.advance_source_byte_observation_off_gate()?;
        self.advance_source_proof_off_gate()
    }

    /// Already captured exact byte accounting is read-only observation work.
    /// It cannot advance source proof, capture a pin, request a writer turn or
    /// change the source owner's preparation/rest deadline.
    pub(crate) fn advance_source_byte_observation_off_gate(&mut self) -> Result<(), StorageError> {
        self.rebase_carried_hold_advance()?;
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        self.accounting.check_qualification(epoch);
        if self.accounting.has_pin() {
            let result = self.accounting.advance_captured(
                &self.shared,
                &mut self.eligible_bytes,
                epoch,
                std::time::Instant::now(),
            );
            if result.is_err() {
                self.retire_online_validation();
            }
            return result;
        }
        self.eligible_bytes.check_qualification(
            self.shared
                .source_continuation_epoch
                .load(Ordering::Acquire),
        );
        if let Err(error) = self
            .eligible_bytes
            .advance(std::time::Instant::now(), &self.shared.evidence)
        {
            self.retire_online_validation();
            return Err(error);
        }
        Ok(())
    }

    /// Mutation-proof preparation stays on the graph's shared source pacing.
    /// Observations have their own captured pages and grant no such authority.
    pub(crate) fn advance_source_proof_off_gate(&mut self) -> Result<[u64; 3], StorageError> {
        self.advance_source_proof_off_gate_with_continuation(false)
    }

    pub(crate) fn advance_source_proof_off_gate_with_continuation(
        &mut self,
        continue_completed: bool,
    ) -> Result<[u64; 3], StorageError> {
        self.rebase_carried_hold_advance()?;
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        if self
            .online_validation
            .as_ref()
            .is_some_and(|walk| !walk.qualifies(epoch))
        {
            self.online_validation = None;
            self.online_license = None;
            return Ok([0, 0, 1]);
        }
        let Some(walk) = self.online_validation.as_mut() else {
            return Ok([0; 3]);
        };
        walk.clear_step_rows();
        if continue_completed
            && walk.is_complete()
            && self.shared.application_commit_profile == RedbCommitProfile::Standard
            && riffdb_storage_api::DURABILITY_JOURNAL_FRAME_VERSION >= 5
            && !self.eligible_bytes.pending()
            && !self.accounting.has_pin()
            && self.shared.published_source_identity()? != Some(walk.source_identity())
        {
            walk.release_completed_pin();
            let source = self.shared.capture_source_validation_pin()?;
            match walk.continue_source(source, epoch) {
                Ok(true) => {}
                Ok(false) => {
                    self.online_validation = None;
                    self.online_license = None;
                    return Ok([0, 0, 1]);
                }
                Err(error) => {
                    self.online_validation = None;
                    self.online_license = None;
                    return Err(error);
                }
            }
        }
        if !walk.is_complete()
            && let Err(error) = walk.advance(
                riffdb_storage_api::EvidencePageLimit::new(256)
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
            )
        {
            self.online_validation = None;
            self.online_license = None;
            return Err(error);
        }
        let [initial, continued] = walk.step_rows();
        walk.release_completed_pin();
        Ok([initial, continued, 0])
    }

    /// `ADR-0413` Amendment 2 decision 4: when a carrying commit's hold
    /// advances were the sole move since this owner's evidence was bound,
    /// and its other mutations alone would have kept the epoch, rebases the
    /// validation, license, eligible-bytes and accounting evidence across
    /// it. Otherwise nothing changes here, and the ordinary qualification
    /// checks revoke the evidence.
    pub(crate) fn rebase_carried_hold_advance(&mut self) -> Result<(), StorageError> {
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        let Some(outcomes) = self.shared.hold_advance_offers.rebase_at(epoch) else {
            return Ok(());
        };
        let due = self.online_validation.as_ref().is_some_and(|walk| {
            walk.is_complete()
                && epoch
                    .checked_sub(1)
                    .is_some_and(|prior| walk.qualifies(prior))
        });
        if due {
            if let Some(walk) = self.online_validation.as_mut() {
                walk.release_completed_pin();
            }
            let source = match self.shared.capture_source_validation_pin() {
                Ok(source) => source,
                Err(error) => {
                    self.retire_online_validation();
                    return Err(error);
                }
            };
            self.rebase_carried_hold_advance_on(source, &outcomes, epoch)?;
        } else {
            self.rebase_carried_hold_evidence(epoch);
        }
        Ok(())
    }

    /// The rebase on an already captured `source` pin at `epoch`.
    pub(super) fn rebase_carried_hold_advance_on(
        &mut self,
        source: crate::source_validation_pin::ValidationSource,
        outcomes: &[crate::store::HoldAdvanceOutcome],
        epoch: u64,
    ) -> Result<(), StorageError> {
        if let Some(walk) = self.online_validation.as_mut()
            && walk.is_complete()
            && epoch
                .checked_sub(1)
                .is_some_and(|prior| walk.qualifies(prior))
        {
            match walk.rebase_carried_hold_advance(source, outcomes, epoch) {
                Ok(true) => {}
                // The ordinary qualification checks revoke it all.
                Ok(false) => return Ok(()),
                Err(error) => {
                    self.retire_online_validation();
                    return Err(error);
                }
            }
        }
        self.rebase_carried_hold_evidence(epoch);
        Ok(())
    }

    fn rebase_carried_hold_evidence(&mut self, epoch: u64) {
        if let Some(license) = self.online_license.as_mut() {
            license.rebase_carried_hold_advance(epoch);
        }
        self.eligible_bytes.rebase_carried_hold_advance(epoch);
        self.accounting.rebase_carried_hold_advance(epoch);
    }

    pub(crate) fn retire_online_validation(&mut self) {
        self.eligible_bytes.retire();
        self.accounting = accounting::ReadOnlyAccounting::default();
        self.online_validation = None;
        self.online_license = None;
    }

    pub(crate) fn flush_source_bytes_for_maintenance(&mut self) -> Result<(), StorageError> {
        if self.shared.write_fenced.load(Ordering::Acquire) || self.shared.is_follower_mode() {
            return Ok(());
        }
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        if epoch == u64::MAX {
            return Ok(());
        }
        self.online_validation = None;
        self.accounting.check_qualification(epoch);
        self.eligible_bytes.check_qualification(epoch);
        self.eligible_bytes.clear_capture_cooldown();
        if !self.accounting.has_pin() && !self.eligible_bytes.pending() {
            let captured = std::time::Instant::now();
            let source = self.shared.capture_source_validation_pin()?;
            self.accounting
                .capture(source, &self.shared, epoch, captured)?;
        }
        for _ in 0..128 {
            if !self.captured_read_only_observation_pending() {
                break;
            }
            self.advance_source_byte_observation_off_gate()?;
        }
        Ok(())
    }

    pub(crate) fn validation_phases(&self) -> [u64; 4] {
        self.online_validation_phases
    }

    pub(crate) fn admission_yields(&self) -> [u64; 5] {
        self.online_admission_yields
    }

    #[cfg(test)]
    pub(crate) fn validation_composite_affinity_for_test(
        &self,
        expected: &riffdb_types::OwnedCapacitySharedV1<
            crate::composite_view::RedbCompositeReadView,
        >,
    ) -> Option<bool> {
        self.online_validation
            .as_ref()?
            .retained_composite_affinity_for_test(expected)
    }

    pub(crate) fn receipt_validation_pending(&self) -> bool {
        self.online_validation
            .as_ref()
            .is_some_and(|walk| !walk.is_complete())
    }

    pub(crate) fn source_proof_continuation_ready(&self) -> bool {
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        self.online_validation
            .as_ref()
            .is_some_and(|walk| walk.qualifies(epoch))
    }

    pub(crate) fn source_proof_continuation_pending(&self) -> Result<bool, StorageError> {
        let epoch = self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        let Some(walk) = self.online_validation.as_ref() else {
            return Ok(false);
        };
        if !walk.qualifies(epoch) {
            return Ok(false);
        }
        if !walk.is_complete() {
            return Ok(true);
        }
        Ok(
            self.shared.application_commit_profile == RedbCommitProfile::Standard
                && riffdb_storage_api::DURABILITY_JOURNAL_FRAME_VERSION >= 5
                && !self.eligible_bytes.pending()
                && !self.accounting.has_pin()
                && self.shared.published_source_identity()? != Some(walk.source_identity()),
        )
    }

    pub(crate) fn captured_observations_pending(&self) -> bool {
        self.receipt_validation_pending()
            || self.eligible_bytes.pending()
            || self.accounting.has_pin()
    }

    pub(crate) fn captured_read_only_observation_pending(&self) -> bool {
        self.eligible_bytes.pending() || self.accounting.has_pin()
    }

    pub(crate) fn reclamation_observation(&self) -> Option<[u64; 8]> {
        self.reclamation_observation
    }

    pub(crate) fn reclamation_yields(&self) -> [u64; 3] {
        self.reclamation_yields
    }

    fn reclaim_at_barrier(&mut self, barrier: Barrier, online: bool) -> Result<bool, Refusal> {
        let current = barrier.observation();
        let Some(previous) = self.observed else {
            self.reclamation_yields[0] = 1;
            self.observed = Some(current);
            return Ok(false);
        };
        if previous.publication == current.publication
            || previous.durable_epoch >= current.durable_epoch
            || previous.history.lineage() != current.history.lineage()
            || previous.history.tail().sequence() < current.history.minimum_resume().sequence()
        {
            self.reclamation_yields[1] = 1;
            self.observed = Some(current);
            return Ok(false);
        }
        drop(crate::changelog_v3_cursor::open(
            &RedbReadAccess::Durable(barrier.root.clone()),
            previous.history.lineage(),
            previous.history.tail(),
        )?);
        let mut derived = self.shared.derived_source_pins.reclamation()?;
        let derived_floor = derived
            .oldest(current.history.lineage())
            .into_iter()
            .chain(
                self.shared
                    .database
                    .source_prefix_pins()
                    .receipt_floor(current.history.lineage())?,
            )
            .min();
        let (floor, observation) = retention::floor(
            &barrier.root,
            current.history,
            previous.history.tail(),
            derived_floor,
        )?;
        self.reclamation_observation = Some(observation);
        if online {
            self.eligible_bytes.capture(
                barrier.root.clone(),
                current.history,
                observation[5],
                std::time::Instant::now(),
            )?;
        }
        let Some(floor) = floor else {
            self.reclamation_yields[2] = 1;
            self.observed = Some(current);
            return Ok(false);
        };
        let validated = barrier.root.clone();
        let write = barrier.begin()?;
        let (receipt, successor) = prepare_control_receipt(
            write.transaction()?,
            write.history(),
            Source::HistoryReclamation,
        )?;
        let mut source_prefix_cut = self
            .shared
            .database
            .source_prefix_pins()
            .prepare_receipt_prune(current.history.lineage(), floor)?;
        crash_edge("reclamation-planned");
        retention::stage(
            write.transaction()?,
            &validated,
            current.history,
            successor,
            floor,
            receipt,
        )?;
        write.validate()?;
        crash_edge("reclamation-staged");
        derived.reserve(current.history.lineage(), floor);
        // Observe the post-commit root so this receipt cannot stimulate itself.
        source_prefix_cut.submission_started();
        let (observation, root, qualification) = write.commit_reclamation()?;
        self.observed = Some(observation);
        if let Some(walk) = self.online_validation.as_mut()
            && let Err(error) = walk.rebase_own_deletion(root, qualification)
        {
            self.online_validation = None;
            self.online_license = None;
            return Err(Refusal::Storage(error));
        }
        crash_edge("continuation-certificate");
        crash_edge("reclamation-committed");
        Ok(true)
    }
}

fn prepare_control_receipt(
    transaction: &WriteTransaction,
    history: History,
    source: Source,
) -> Result<(PreparedHistoryAdvance, History), StorageError> {
    if !matches!(
        source,
        Source::ReplicationSourceHold | Source::HistoryReclamation
    ) {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let (sequence, _) = history
        .expected_allocator()
        .allocate_one()
        .map_err(value_error)?;
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: history.lineage().database_id(),
            history_incarnation: history.lineage().history_incarnation(),
            predecessor: Some(history.tail().sequence()),
            sequence,
            predecessor_frontier: history.tail().frontier(),
            covered_frontier: history.tail().frontier(),
            prior_history_hash: history.tail().history_hash(),
        },
        source,
        Vec::new(),
        history.lineage().catalog_digest(),
    )
    .map_err(value_error)?;
    Ok((
        PreparedHistoryAdvance::prepare(transaction, &receipt)?,
        history.advance(&receipt).map_err(value_error)?,
    ))
}

pub(super) fn crash_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_V3_SOURCE_CONTROL_EDGE")
        .ok()
        .as_deref()
        == Some(_edge)
    {
        std::process::exit(93);
    }
}
