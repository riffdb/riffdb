//! The primary's side of the contract cutover quorum (`ADR-0380` decisions 1,
//! 2, 10, 11 and 12, `MIG-023`, `REP-006`).
//!
//! Followers report on each registered stream open: stage readiness for an
//! operation, a prepared attempt, or a refusal to prepare one. The source
//! records the latest report of each registered follower here; the proposal
//! driver reads it to decide readiness before it proposes and `Held(C)`
//! while a proposal waits, and the status read reports the counts.
//!
//! Who counts is a [`CutoverCountingSets`]. Without an ADR-0387 control
//! plane the counting set is the registered followers
//! ([`RegisteredFollowerCountingSets`]). Under a control plane the counting
//! sets are the voter configurations in effect at the primary's epoch
//! ([`ControlPlaneCountingSets`]), each excluding the primary and never
//! counting learners.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use riffdb_service::{CutoverAttemptV1, CutoverStreamReportsV1};
use riffdb_storage_api::ChangelogHistoryPointV3;
use riffdb_types::ContractMigrationOperationId;

/// The readiness lag bound, in changelog sequences between the primary's head
/// and the follower's acknowledged position (`ADR-0380` decision 2). Lag is
/// measured in sequences, never wall-clock time (`REP-004`). The value is
/// derived from the committed measurement in
/// `release/evidence/wp-958/cutover-write-park.json` by the rule recorded
/// there; `scripts/check-cutover-write-park-evidence` fails when they differ
/// (`CQA-009`).
pub(crate) const READINESS_LAG_BOUND_SEQUENCES: u64 = 400;

/// The readiness lag bound in changelog frame bytes: the frames, one receipt
/// each as the source emits them, a ready follower still has to receive from
/// its acknowledged position (`ADR-0380` decision 2). From the committed
/// write-park evidence, checked by `scripts/check-cutover-write-park-evidence`
/// (`CQA-009`).
pub(crate) const READINESS_LAG_BOUND_BYTES: u64 = 8_388_608;

/// The bytes of the changelog frames, one receipt each as the source emits
/// them, after `after` up to `head` or the end of `snapshot`, whichever comes
/// first. `None` when they are more than `max_frames` frames or `max_bytes`
/// bytes, or cannot be framed from `snapshot`; at most `max_frames + 1`
/// frames are read.
pub(crate) fn lag_frame_bytes(
    snapshot: &dyn riffdb_storage_api::PublishedDurableSnapshot,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    after: ChangelogHistoryPointV3,
    head: ChangelogHistoryPointV3,
    max_frames: u64,
    max_bytes: u64,
) -> Option<u64> {
    let handshake = riffdb_storage_api::ReplicationHandshakeV3::new(
        lineage,
        after,
        riffdb_storage_api::ChangelogFrameV3::IDENTITY,
        lineage.catalog_digest(),
        riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
    )
    .ok()?;
    let mut cursor = riffdb_storage_api::ChangelogFrameCursorV3::open(snapshot, handshake).ok()?;
    let mut frames = 0_u64;
    let mut bytes = 0_u64;
    while cursor.position().sequence() < head.sequence() {
        let Some(frame) = cursor.next_frame().ok()? else {
            break;
        };
        frames = frames.saturating_add(1);
        bytes = bytes.saturating_add(u64::try_from(frame.as_bytes().len()).unwrap_or(u64::MAX));
        if frames > max_frames || bytes > max_bytes {
            return None;
        }
    }
    Some(bytes)
}

/// How often a converged stage rechecks readiness while it keeps catching up.
pub(crate) const READINESS_RECHECK: Duration = Duration::from_millis(200);

/// The measured swap budget subtracted from the park ceiling for the
/// proposal deadline (`ADR-0380` decision 11): hold to release of an
/// activated swap, with margin, plus [`HELD_NOTICE_DELIVERY_BUDGET`]. From
/// the committed write-park evidence, checked by
/// `scripts/check-cutover-write-park-evidence` (`CQA-009`).
pub(crate) const PROPOSAL_SWAP_BUDGET: Duration = Duration::from_millis(1_550);

/// At most this many members are tracked; a full table evicts its stalest
/// report first. Registrations are bounded far below it in practice.
const MAX_TRACKED_MEMBERS: usize = 256;

/// One cutover attempt's hold deadline D (`ADR-0380` Amendment 3 item 1):
/// the instant the gate entered proposal mode, plus the park ceiling, minus
/// [`PROPOSAL_SWAP_BUDGET`]. Every write parks at or after that instant, so D
/// leaves each one the whole swap budget. The drain, the final replay,
/// compose and the quorum wait each stop at D, and `Activating` is written
/// only before it. In fixture builds the time a test holds the driver at a
/// barrier is not counted (`online_cutover_probe::credited_parks`); induced
/// slowness is.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HoldDeadline {
    at: Instant,
    #[cfg(feature = "test-fixtures")]
    credited_at_start: Duration,
}

impl HoldDeadline {
    /// The deadline of an attempt whose gate enters proposal mode now.
    #[must_use]
    pub(crate) fn starting_now() -> Self {
        Self {
            at: Instant::now()
                + Duration::from_millis(riffdb_storage_api::CUTOVER_HOLD_MAX_DURATION_MS)
                    .saturating_sub(PROPOSAL_SWAP_BUDGET),
            #[cfg(feature = "test-fixtures")]
            credited_at_start: crate::online_cutover_probe::credited_parks(),
        }
    }

    /// The deadline's instant.
    #[must_use]
    pub(crate) fn instant(&self) -> Instant {
        #[cfg(feature = "test-fixtures")]
        {
            self.at
                + crate::online_cutover_probe::credited_parks()
                    .saturating_sub(self.credited_at_start)
        }
        #[cfg(not(feature = "test-fixtures"))]
        {
            self.at
        }
    }

    /// Whether the deadline has passed.
    #[must_use]
    pub(crate) fn passed(&self) -> bool {
        Instant::now() >= self.instant()
    }

    /// Runs `step` until it finishes or the deadline passes; `None` when the
    /// deadline passed first.
    pub(crate) async fn bound<F: std::future::Future>(&self, step: F) -> Option<F::Output> {
        let mut step = std::pin::pin!(step);
        loop {
            let at = tokio::time::Instant::from_std(self.instant());
            if let Ok(output) = tokio::time::timeout_at(at, &mut step).await {
                return Some(output);
            }
            if self.passed() {
                return None;
            }
        }
    }
}

/// The activation threshold of a counting set of `size` members under the
/// acknowledgement count `k`: `min(K + 1, |S|)` (`ADR-0380` decision 1).
#[must_use]
pub(crate) fn activation_threshold(k: NonZeroU32, size: usize) -> usize {
    usize::try_from(k.get())
        .unwrap_or(usize::MAX)
        .saturating_add(1)
        .min(size)
}

/// One counting set: its size and, when it names its members, who they
/// are. A set that does not name them admits every registered reporter (the
/// registered followers rule: only a registered follower's open reports).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CountingSet {
    pub(crate) size: usize,
    pub(crate) members: Option<BTreeSet<[u8; 16]>>,
}

impl CountingSet {
    fn admits(&self, member: &[u8; 16]) -> bool {
        self.members
            .as_ref()
            .is_none_or(|members| members.contains(member))
    }
}

/// The counting sets in effect at the primary's epoch, each without the
/// primary; learners never count. WP-959 implements this for an ADR-0387
/// control plane.
pub(crate) trait CutoverCountingSets: Send + Sync {
    /// The counting sets now, or `None` when they cannot be known (fail
    /// closed: nothing is ready and nothing is held).
    fn counting_sets(&self) -> Option<Vec<CountingSet>>;
}

/// Without a control plane: the registered followers, restricted to the
/// configured quorum voters when a voter list is configured, as quorum
/// releases count them.
pub(crate) struct RegisteredFollowerCountingSets {
    ports: riffdb_storage_redb::RedbSharedPorts,
    voters: Option<crate::control_plane_host::VoterPopulation>,
}

impl RegisteredFollowerCountingSets {
    pub(crate) fn new(
        ports: riffdb_storage_redb::RedbSharedPorts,
        voters: Option<crate::control_plane_host::VoterPopulation>,
    ) -> Self {
        Self { ports, voters }
    }
}

impl CutoverCountingSets for RegisteredFollowerCountingSets {
    fn counting_sets(&self) -> Option<Vec<CountingSet>> {
        let voters = self.voters.as_ref().map(|population| population());
        let progress = self
            .ports
            .observe_replication_source_progress_for_voters_v3(voters.as_deref())
            .ok()?;
        Some(vec![CountingSet {
            size: usize::try_from(progress.follower_count()).ok()?,
            members: voters.as_ref().map(|voters| {
                voters
                    .iter()
                    .map(|voter| *voter.as_bytes())
                    .collect::<BTreeSet<_>>()
            }),
        }])
    }
}

/// Under an ADR-0387 control plane: each voter configuration in effect at the
/// primary's epoch (one configuration, each half of a joint one, and from the
/// start of a voter-removal barrier the current and proposed ones), each
/// excluding the primary; learners never count (`ADR-0380` decision 1).
pub(crate) struct ControlPlaneCountingSets {
    database: Option<riffdb_types::DatabaseAlias>,
}

impl CutoverCountingSets for ControlPlaneCountingSets {
    fn counting_sets(&self) -> Option<Vec<CountingSet>> {
        let _scope = crate::seam_node_state::enter_optional_database(self.database.clone());
        let specs = crate::control_plane_host::cutover_counting_sets()?;
        Some(
            specs
                .into_iter()
                .map(|spec| CountingSet {
                    size: spec.size,
                    members: Some(spec.members),
                })
                .collect(),
        )
    }
}

/// Test-only counting set that always reports unknown (`None`), proving
/// fail-closed behavior.
#[cfg(test)]
pub(crate) struct PendingControlPlaneCountingSets;

#[cfg(test)]
impl CutoverCountingSets for PendingControlPlaneCountingSets {
    fn counting_sets(&self) -> Option<Vec<CountingSet>> {
        None
    }
}

/// The effective cutover mode and counting sets for one leadership epoch
/// (`ADR-0380` decisions 1 and 13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EpochCutoverMode {
    /// Local acknowledgement governs this epoch: `Held(C)` is immediate.
    Local,
    /// Quorum acknowledgement governs this epoch with epoch-bound `k` and
    /// counting sets.
    Quorum {
        k: NonZeroU32,
        sets: Vec<CountingSet>,
    },
    /// Designation policy or counting sets are unavailable (fail closed).
    Unavailable,
}

/// A composed proposed `C` frame shipped once after `P` to caught-up followers
/// while the receipt is `Proposed` (`ADR-0380` decision 8).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProposedCutoverFrame {
    pub(crate) binding: ProposalBinding,
    pub(crate) frame_bytes: Vec<u8>,
}

/// The quorum policy of the primary's epoch: `K` and the voter restriction,
/// read from the control plane's applied voters when one is configured.
#[derive(Clone)]
pub(crate) struct CutoverQuorumPolicy {
    pub(crate) k: NonZeroU32,
    pub(crate) quorum_ack_timeout: Duration,
    pub(crate) voters: Option<crate::control_plane_host::VoterPopulation>,
}

/// The order of one stream open among all opens this source received.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct OpenStamp(u64);

#[derive(Clone, Copy, Debug)]
struct MemberReport {
    opened: OpenStamp,
    epoch: u64,
    acknowledged: ChangelogHistoryPointV3,
    at: Instant,
    reports: CutoverStreamReportsV1,
}

/// What a waiting proposal found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeldState {
    /// Every counting set has its threshold of prepared members.
    Held,
    /// Not yet held.
    Waiting,
    /// A counting member refused to prepare this attempt.
    Refused,
}

/// Readiness and preparation counts for the status read (`ADR-0380`
/// decision 17).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CutoverQuorumCounts {
    pub(crate) stage_ready: u32,
    pub(crate) prepared: u32,
    pub(crate) required: u32,
}

/// A proposal attempt as the primary composed it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProposalBinding {
    pub(crate) attempt: CutoverAttemptV1,
    /// `P`, the predecessor tail `C` is bound to.
    pub(crate) predecessor: ChangelogHistoryPointV3,
    /// The primary's leadership epoch the reports must name.
    pub(crate) epoch: u64,
}

/// The per-database report table, the held notice and their wake-ups.
pub(crate) struct CutoverQuorum {
    policy: CutoverQuorumPolicy,
    report_lifetime: Duration,
    counting: Box<dyn CutoverCountingSets>,
    members: Mutex<BTreeMap<[u8; 16], MemberReport>>,
    /// The next open's stamp.
    opens: std::sync::atomic::AtomicU64,
    proposal: Mutex<Option<ProposalBinding>>,
    /// The hold-row freeze this primary's source shares (`ADR-0380`
    /// decisions 5 and 8).
    hold_rows: Arc<HoldRowGate>,
    changed: tokio::sync::watch::Sender<u64>,
    /// The active composed `C` frame while `Proposed`, watched by open
    /// follower streams so caught-up followers receive `C` promptly
    /// (`ADR-0380` decision 8). Cleared on withdrawal or `Activating`.
    proposed_frame: tokio::sync::watch::Sender<Option<ProposedCutoverFrame>>,
    held: tokio::sync::watch::Sender<Option<CutoverAttemptV1>>,
    /// Streams watching for the held notice that have not ended yet; a
    /// stream ends right after it hands the notice to its transport.
    held_streams: Arc<tokio::sync::watch::Sender<usize>>,
    /// The follower points the source counts in memory, bound once at
    /// composition, for the readiness lag fixture's health read (`ADR-0413`
    /// Amendment 1 decision 5).
    acknowledged_points: std::sync::OnceLock<Arc<crate::replication_source::AcknowledgedPoints>>,
    /// Under a control plane, reads the replicated policy of this node's own
    /// applied designation at an epoch (`ADR-0380` decision 1, annex 4.8).
    designation_policy: std::sync::OnceLock<crate::control_plane_host::DesignationPolicy>,
    /// True while this primary is under a new-epoch unheld-`C` activation hold
    /// (`ADR-0380` decision 14) and has not yet announced `CutoverHeld`.
    unheld_cutover_active: std::sync::atomic::AtomicBool,
    database: Option<riffdb_types::DatabaseAlias>,
}

impl std::fmt::Debug for CutoverQuorum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CutoverQuorum")
            .field("k", &self.policy.k)
            .field("quorum_ack_timeout", &self.policy.quorum_ack_timeout)
            .field("voters_restricted", &self.policy.voters.is_some())
            .finish_non_exhaustive()
    }
}

impl CutoverQuorum {
    /// A quorum primary's table. A report lives for `report_lifetime`, twice
    /// the source's stream idle limit (`ADR-0380` decision 2).
    pub(crate) fn new(
        policy: CutoverQuorumPolicy,
        report_lifetime: Duration,
        counting: Box<dyn CutoverCountingSets>,
    ) -> Arc<Self> {
        Arc::new(Self {
            policy,
            report_lifetime,
            counting,
            members: Mutex::new(BTreeMap::new()),
            opens: std::sync::atomic::AtomicU64::new(0),
            proposal: Mutex::new(None),
            hold_rows: HoldRowGate::new(),
            changed: tokio::sync::watch::channel(0).0,
            proposed_frame: tokio::sync::watch::channel(None).0,
            held: tokio::sync::watch::channel(None).0,
            held_streams: Arc::new(tokio::sync::watch::channel(0).0),
            acknowledged_points: std::sync::OnceLock::new(),
            designation_policy: std::sync::OnceLock::new(),
            unheld_cutover_active: std::sync::atomic::AtomicBool::new(false),
            database: crate::seam_node_state::active_database_alias(),
        })
    }

    pub(crate) fn set_unheld_cutover_active(&self, active: bool) {
        self.unheld_cutover_active
            .store(active, std::sync::atomic::Ordering::Release);
    }

    #[must_use]
    pub(crate) fn is_unheld_cutover_active(&self) -> bool {
        self.unheld_cutover_active
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Binds the control plane's epoch-bound designation policy once, at
    /// composition (`ADR-0380` decision 1).
    pub(crate) fn bind_designation_policy(
        &self,
        policy: crate::control_plane_host::DesignationPolicy,
    ) {
        let _ = self.designation_policy.set(policy);
    }

    /// The counting sets of this process's configuration.
    pub(crate) fn counting_sets_for(
        ports: riffdb_storage_redb::RedbSharedPorts,
        voters: Option<crate::control_plane_host::VoterPopulation>,
    ) -> Box<dyn CutoverCountingSets> {
        if crate::control_plane_host::hosted() {
            Box::new(ControlPlaneCountingSets {
                database: crate::seam_node_state::active_database_alias(),
            })
        } else {
            Box::new(RegisteredFollowerCountingSets::new(ports, voters))
        }
    }

    /// Resolves the effective cutover mode (`Local`, `Quorum { k, sets }`, or
    /// `Unavailable`) for `epoch` (`ADR-0380` decisions 1 and 13).
    pub(crate) fn epoch_mode(&self, epoch: u64) -> EpochCutoverMode {
        let k = if let Some(policy_fn) = self.designation_policy.get() {
            let Some(epoch) = riffdb_types::LeadershipEpochV1::new(epoch) else {
                return EpochCutoverMode::Unavailable;
            };
            let Some(policy) = policy_fn(epoch) else {
                return EpochCutoverMode::Unavailable;
            };
            match policy.mode {
                riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Local => {
                    return EpochCutoverMode::Local;
                }
                riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Quorum => {
                    let Some(k) = NonZeroU32::new(policy.acknowledgement_count) else {
                        return EpochCutoverMode::Unavailable;
                    };
                    k
                }
            }
        } else {
            self.policy.k
        };
        let Some(sets) = self.counting.counting_sets() else {
            return EpochCutoverMode::Unavailable;
        };
        EpochCutoverMode::Quorum { k, sets }
    }

    /// Whether `epoch` is governed by local acknowledgement under a control
    /// plane, in which case `Held(C)` is immediate (`ADR-0380` decision 13).
    pub(crate) fn is_local_at_epoch(&self, epoch: u64) -> bool {
        matches!(self.epoch_mode(epoch), EpochCutoverMode::Local)
    }

    /// Publishes or clears the composed `C` frame while `Proposed` (`ADR-0380`
    /// decision 8). Open follower streams watch this channel and ship `C` once
    /// after `P`.
    pub(crate) fn publish_proposed_frame(&self, frame: Option<ProposedCutoverFrame>) {
        self.proposed_frame.send_replace(frame);
    }

    /// Watches the active proposed `C` frame for open follower streams.
    pub(crate) fn subscribe_proposed_frame(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ProposedCutoverFrame>> {
        self.proposed_frame.subscribe()
    }

    pub(crate) const fn policy(&self) -> &CutoverQuorumPolicy {
        &self.policy
    }

    /// Stamps one stream open, in the order the opens arrive.
    pub(crate) fn stamp_open(&self) -> OpenStamp {
        OpenStamp(
            self.opens
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Records the latest open of a registered follower, as stamped now.
    #[cfg(test)]
    pub(crate) fn record(
        &self,
        hold: [u8; 16],
        epoch: u64,
        acknowledged: ChangelogHistoryPointV3,
        reports: CutoverStreamReportsV1,
        now: Instant,
    ) {
        self.record_opened(self.stamp_open(), hold, epoch, acknowledged, reports, now);
    }

    /// Convenience wrapper using the cutover quorum's current monotonic time.
    pub(crate) fn record_opened_now(
        &self,
        opened: OpenStamp,
        hold: [u8; 16],
        epoch: u64,
        acknowledged: ChangelogHistoryPointV3,
        reports: CutoverStreamReportsV1,
    ) {
        self.record_opened(opened, hold, epoch, acknowledged, reports, Instant::now());
    }

    /// Convenience wrapper renewing a hold at the cutover quorum's current monotonic time.
    pub(crate) fn renew_now(
        &self,
        hold: [u8; 16],
        epoch: u64,
        acknowledged: ChangelogHistoryPointV3,
    ) {
        self.renew(hold, epoch, acknowledged, Instant::now());
    }

    /// Records an open of a registered follower once its acknowledgement is
    /// applied (`ADR-0416` decision 2). A later open replaces the member's
    /// previous report, so an open without a readiness report leaves
    /// readiness. An open stamped before the member's current report is
    /// ignored: a slow earlier open's acknowledgement never replaces a later
    /// open's reports.
    pub(crate) fn record_opened(
        &self,
        opened: OpenStamp,
        hold: [u8; 16],
        epoch: u64,
        acknowledged: ChangelogHistoryPointV3,
        reports: CutoverStreamReportsV1,
        now: Instant,
    ) {
        // Under a control plane, counting sets are read dynamically from the
        // applied voter configurations, so every registered follower open is
        // recorded and filtered at evaluation time (`ADR-0380` decision 1).
        if self.designation_policy.get().is_none()
            && self.policy.voters.as_ref().is_some_and(|population| {
                !population().iter().any(|voter| *voter.as_bytes() == hold)
            })
        {
            return;
        }
        {
            let mut members = self.members.lock().unwrap_or_else(PoisonError::into_inner);
            if members
                .get(&hold)
                .is_some_and(|current| current.opened > opened)
            {
                return;
            }
            if !members.contains_key(&hold) && members.len() >= MAX_TRACKED_MEMBERS {
                let stalest = members
                    .iter()
                    .min_by_key(|(_, report)| report.at)
                    .map(|(hold, _)| *hold);
                if let Some(stalest) = stalest {
                    members.remove(&stalest);
                }
            }
            members.insert(
                hold,
                MemberReport {
                    opened,
                    epoch,
                    acknowledged,
                    at: now,
                    reports,
                },
            );
        }
        self.changed.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    /// Renews the hold's latest open report with an acknowledgement on its
    /// open stream (`ADR-0413` decision 2): the acknowledged position
    /// advances and the report lives on, under the same epoch. The cutover
    /// reports stay those of the latest open, which alone carries them; a
    /// follower whose reports change opens again. A hold with no report, a
    /// report under another epoch, or an older point changes nothing.
    pub(crate) fn renew(
        &self,
        hold: [u8; 16],
        epoch: u64,
        acknowledged: ChangelogHistoryPointV3,
        now: Instant,
    ) {
        {
            let mut members = self.members.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(report) = members.get_mut(&hold) else {
                return;
            };
            if report.epoch != epoch || acknowledged.sequence() < report.acknowledged.sequence() {
                return;
            }
            report.acknowledged = acknowledged;
            report.at = now;
        }
        self.changed.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    fn live_reports(&self, now: Instant) -> Vec<([u8; 16], MemberReport)> {
        self.members
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(_, report)| now.saturating_duration_since(report.at) <= self.report_lifetime)
            .map(|(hold, report)| (*hold, *report))
            .collect()
    }

    fn is_ready(
        report: &MemberReport,
        operation: ContractMigrationOperationId,
        head: ChangelogHistoryPointV3,
        epoch: u64,
    ) -> bool {
        report.epoch == epoch
            && report.reports.stage_ready == Some(operation)
            && head
                .sequence()
                .get()
                .saturating_sub(report.acknowledged.sequence().get())
                <= READINESS_LAG_BOUND_SEQUENCES
    }

    /// Whether every counting set has its threshold of members ready for
    /// `operation` inside the lag bound of `head` (`ADR-0380` decision 2):
    /// inside the sequence bound, and, by `within_bytes`, inside the byte
    /// bound of the frames from the member's acknowledged position. Readiness
    /// is never evidence for `Held`.
    pub(crate) fn ready(
        &self,
        operation: ContractMigrationOperationId,
        head: ChangelogHistoryPointV3,
        epoch: u64,
        now: Instant,
        within_bytes: &dyn Fn(ChangelogHistoryPointV3) -> bool,
    ) -> bool {
        // ADR-0380 decisions 2 and 13: a proposal starts only when membership
        // is a single configuration with no barrier, joint phase, or voter
        // change in flight.
        if self.designation_policy.get().is_some() {
            let _scope = crate::seam_node_state::enter_optional_database(self.database.clone());
            if crate::control_plane_host::membership_change_in_flight() {
                return false;
            }
        }
        let (k, sets) = match self.epoch_mode(epoch) {
            EpochCutoverMode::Local => return true,
            EpochCutoverMode::Unavailable => return false,
            EpochCutoverMode::Quorum { k, sets } => (k, sets),
        };
        let reports = self.live_reports(now);
        sets.iter().all(|set| {
            reports
                .iter()
                .filter(|(hold, report)| {
                    set.admits(hold)
                        && Self::is_ready(report, operation, head, epoch)
                        && within_bytes(report.acknowledged)
                })
                .count()
                >= activation_threshold(k, set.size)
        })
    }

    fn is_prepared(report: &MemberReport, binding: &ProposalBinding) -> bool {
        report.epoch == binding.epoch
            && report.acknowledged == binding.predecessor
            && report.reports.prepared == Some(binding.attempt)
    }

    fn refused(report: &MemberReport, binding: &ProposalBinding) -> bool {
        report.reports.refused.is_some_and(|refused| {
            refused.operation_id == binding.attempt.operation_id
                && refused.attempt == binding.attempt.attempt
        })
    }

    /// `Held(C)` for `binding` (`ADR-0380` decision 1): in every counting
    /// set, the threshold of distinct members are prepared for this attempt
    /// at `P` under the primary's epoch. A member that has applied `C`
    /// reports on the successor's lineage, which only exists once the
    /// cutover is held, so before activation only prepared reports count.
    pub(crate) fn held_state(&self, binding: &ProposalBinding, now: Instant) -> HeldState {
        let (k, sets) = match self.epoch_mode(binding.epoch) {
            EpochCutoverMode::Local => return HeldState::Held,
            EpochCutoverMode::Unavailable => return HeldState::Waiting,
            EpochCutoverMode::Quorum { k, sets } => (k, sets),
        };
        let reports = self.live_reports(now);
        if reports.iter().any(|(hold, report)| {
            sets.iter().any(|set| set.admits(hold)) && Self::refused(report, binding)
        }) {
            return HeldState::Refused;
        }
        let held = sets.iter().all(|set| {
            reports
                .iter()
                .filter(|(hold, report)| set.admits(hold) && Self::is_prepared(report, binding))
                .count()
                >= activation_threshold(k, set.size)
        });
        if held {
            HeldState::Held
        } else {
            HeldState::Waiting
        }
    }

    /// Waits for `Held(C)`, a refusal, `deadline` or `interrupted`, whichever
    /// comes first. Each wake re-evaluates the table, so nothing is missed.
    pub(crate) async fn wait_held(
        &self,
        binding: &ProposalBinding,
        deadline: tokio::time::Instant,
        interrupted: impl Fn() -> bool,
        interrupt: &tokio::sync::Notify,
    ) -> ProposalWait {
        let mut changed = self.changed.subscribe();
        loop {
            let _ = changed.borrow_and_update();
            if interrupted() {
                return ProposalWait::Interrupted;
            }
            match self.held_state(binding, Instant::now()) {
                HeldState::Held => return ProposalWait::Held,
                HeldState::Refused => return ProposalWait::Refused,
                HeldState::Waiting => {}
            }
            tokio::select! {
                changed = changed.changed() => {
                    if changed.is_err() {
                        return ProposalWait::Deadline;
                    }
                }
                () = interrupt.notified() => {}
                () = tokio::time::sleep_until(deadline) => return ProposalWait::Deadline,
            }
        }
    }

    /// The hold-row freeze this table's source shares.
    pub(crate) fn hold_rows(&self) -> Arc<HoldRowGate> {
        Arc::clone(&self.hold_rows)
    }

    /// Binds the source's counted points once, at composition.
    pub(crate) fn bind_acknowledged_points(
        &self,
        points: Arc<crate::replication_source::AcknowledgedPoints>,
    ) {
        let _ = self.acknowledged_points.set(points);
    }

    /// The source's counted points, when bound.
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn acknowledged_points(
        &self,
    ) -> Option<&Arc<crate::replication_source::AcknowledgedPoints>> {
        self.acknowledged_points.get()
    }

    /// Publishes the attempt the primary is proposing, for the status counts.
    /// Clearing the proposal also stops open streams from shipping `C`.
    pub(crate) fn set_proposal(&self, binding: Option<ProposalBinding>) {
        if binding.is_none() {
            self.proposed_frame.send_replace(None);
        }
        *self.proposal.lock().unwrap_or_else(PoisonError::into_inner) = binding;
    }

    /// The counts the status read reports for `operation` (`ADR-0380`
    /// decision 17): ready and prepared members of the counting sets, and the
    /// threshold the largest set needs.
    pub(crate) fn counts(
        &self,
        operation: ContractMigrationOperationId,
        head: Option<ChangelogHistoryPointV3>,
        current_epoch: Option<u64>,
        now: Instant,
    ) -> CutoverQuorumCounts {
        let proposal = *self.proposal.lock().unwrap_or_else(PoisonError::into_inner);
        let reports = self.live_reports(now);
        let epoch_hint = proposal
            .map(|binding| binding.epoch)
            .or_else(|| reports.iter().map(|(_, report)| report.epoch).max())
            .or(current_epoch);
        let (k, sets) = if let Some(epoch) = epoch_hint {
            match self.epoch_mode(epoch) {
                EpochCutoverMode::Quorum { k, sets } => (k, sets),
                EpochCutoverMode::Local | EpochCutoverMode::Unavailable => {
                    return CutoverQuorumCounts::default();
                }
            }
        } else if self.designation_policy.get().is_some() {
            return CutoverQuorumCounts::default();
        } else {
            let Some(sets) = self.counting.counting_sets() else {
                return CutoverQuorumCounts::default();
            };
            (self.policy.k, sets)
        };
        let counted = |hold: &[u8; 16]| sets.iter().any(|set| set.admits(hold));
        let stage_ready = head.map_or(0, |head| {
            reports
                .iter()
                .filter(|(hold, report)| {
                    counted(hold) && Self::is_ready(report, operation, head, report.epoch)
                })
                .count()
        });
        let prepared = proposal
            .filter(|binding| binding.attempt.operation_id == operation)
            .map_or(0, |binding| {
                reports
                    .iter()
                    .filter(|(hold, report)| counted(hold) && Self::is_prepared(report, &binding))
                    .count()
            });
        let required = sets
            .iter()
            .map(|set| activation_threshold(k, set.size))
            .max()
            .unwrap_or(0);
        let clamp = |value: usize| u32::try_from(value).unwrap_or(u32::MAX);
        CutoverQuorumCounts {
            stage_ready: clamp(stage_ready),
            prepared: clamp(prepared),
            required: clamp(required),
        }
    }

    /// Watches report-table updates (used by the new-epoch unheld-`C`
    /// activation hold to observe prepared markers arriving without stage
    /// readiness, `ADR-0380` decision 14).
    pub(crate) fn subscribe_changed(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Returns the hold IDs of live members that reported a prepared marker
    /// matching `attempt` under `epoch` (without requiring stage readiness,
    /// `ADR-0380` decision 14).
    pub(crate) fn prepared_members_at_epoch(
        &self,
        attempt: CutoverAttemptV1,
        epoch: u64,
        now: Instant,
    ) -> Vec<[u8; 16]> {
        self.live_reports(now)
            .into_iter()
            .filter_map(|(hold, report)| {
                (report.epoch == epoch && report.reports.prepared == Some(attempt)).then_some(hold)
            })
            .collect()
    }

    /// Announces that the primary holds `attempt` and is activating it: every
    /// open stream sends the held notice and ships no further frame
    /// (`ADR-0380` decision 10).
    pub(crate) fn announce_held(&self, attempt: CutoverAttemptV1) {
        self.proposed_frame.send_replace(None);
        self.held.send_replace(Some(attempt));
    }

    /// The held notice, watched by every open stream.
    pub(crate) fn subscribe_held(&self) -> tokio::sync::watch::Receiver<Option<CutoverAttemptV1>> {
        self.held.subscribe()
    }

    /// Whether `point` is the exact cutover position `C` of an announced held
    /// cutover (`ADR-0380` decision 10). A follower that received `cutover_held`
    /// and swapped its stage to `C` before the primary finishes swapping its
    /// own store may reopen at `C` against the still-closing predecessor (`P`);
    /// answering retryable `Unavailable` instead of fatal `InvalidPosition`
    /// lets it reconnect once the successor installs.
    pub(crate) fn is_announced_held_cutover_point(
        &self,
        point: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> bool {
        self.held.borrow().is_some_and(|attempt| {
            point.sequence().get() == attempt.cutover_sequence.get()
                && point.history_hash() == attempt.cutover_history_hash
        })
    }

    /// Counts one open stream until the guard drops, so the swap can wait for
    /// every stream to have handed the held notice to its transport before
    /// the transport shuts (`ADR-0380` decision 10).
    pub(crate) fn track_held_stream(&self) -> HeldStreamGuard {
        self.held_streams
            .send_modify(|open| *open = open.saturating_add(1));
        HeldStreamGuard(Arc::clone(&self.held_streams))
    }

    /// Waits until every stream open when the held notice was announced has
    /// ended. Each ends right after it sends the notice; the caller bounds
    /// the wait.
    pub(crate) async fn wait_held_delivered(&self) {
        let mut open = self.held_streams.subscribe();
        let _ = open.wait_for(|open| *open == 0).await;
    }
}

/// One open stream that watches for the held notice.
pub(crate) struct HeldStreamGuard(Arc<tokio::sync::watch::Sender<usize>>);

impl Drop for HeldStreamGuard {
    fn drop(&mut self) {
        self.0.send_modify(|open| *open = open.saturating_sub(1));
    }
}

/// The longest the swap waits for open streams to send the held notice
/// before it shuts the transport; a stream that misses it learns the cutover
/// on its next open (`ADR-0380` decision 10). Part of the swap budget.
pub(crate) const HELD_NOTICE_DELIVERY_BUDGET: Duration = Duration::from_millis(250);

/// An open proposal freeze; dropping it ends the hold-row freeze and, on a
/// quorum primary, the proposal's status counts.
#[must_use = "the freeze ends when the guard drops"]
pub(crate) struct CutoverFreeze {
    quorum: Option<Arc<CutoverQuorum>>,
    _rows: HoldRowFreeze,
}

impl CutoverFreeze {
    /// Freezes `rows` for a proposal; `quorum` is the primary's report
    /// table, when it acknowledges by quorum.
    pub(crate) fn begin(rows: &Arc<HoldRowGate>, quorum: Option<Arc<CutoverQuorum>>) -> Self {
        Self {
            quorum,
            _rows: rows.begin_freeze(),
        }
    }
}

impl Drop for CutoverFreeze {
    fn drop(&mut self) {
        if let Some(quorum) = &self.quorum {
            quorum.set_proposal(None);
        }
    }
}

/// The hold-row freeze of a primary whose source serves registered
/// followers, whatever its acknowledgement mode (`ADR-0380` decisions 5 and
/// 8): nothing commits while a cutover proposal is open, a follower's hold
/// row included. Only the counting of reports is quorum-only
/// ([`CutoverQuorum`]).
pub(crate) struct HoldRowGate {
    /// Open freezes: while above zero, follower opens advance no hold row.
    /// Admission of an acknowledgement and the start of a freeze take this
    /// lock, so no acknowledgement is admitted once a freeze has begun.
    freezes: Mutex<usize>,
    /// Acknowledgements admitted before a freeze that have not finished; a
    /// freeze waits for them before `P` is read (`ADR-0380` decisions 5 and
    /// 8).
    acknowledgements: Arc<tokio::sync::watch::Sender<usize>>,
    /// The source's Standard-profile hold advance offers, bound once at
    /// composition, which a freeze withdraws (`ADR-0413` Amendment 2
    /// decision 2).
    hold_advance_offers: std::sync::OnceLock<riffdb_storage_redb::RedbHoldAdvanceOffers>,
}

impl std::fmt::Debug for HoldRowGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HoldRowGate")
            .field("frozen", &self.frozen())
            .finish_non_exhaustive()
    }
}

impl HoldRowGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            freezes: Mutex::new(0),
            acknowledgements: Arc::new(tokio::sync::watch::channel(0).0),
            hold_advance_offers: std::sync::OnceLock::new(),
        })
    }

    /// Freezes hold rows from before `P` is read until the attempt ends
    /// (`ADR-0380` decisions 5 and 8); the guard ends the freeze.
    /// No acknowledgement is admitted once it returns; those admitted
    /// before it are waited for by [`Self::drain_acknowledgements`].
    ///
    /// Under the Standard profile an untaken hold advance offer holds an
    /// admission too; the freeze withdraws every one after it stops new
    /// admissions, so the drain waits only for offers a carrying transaction
    /// already took (`ADR-0413` Amendment 2 decision 2). The withdrawal
    /// recovers a poisoned slot lock, so no untaken offer outlives the
    /// freeze's start.
    pub(crate) fn begin_freeze(self: &Arc<Self>) -> HoldRowFreeze {
        let mut freezes = self.freezes.lock().unwrap_or_else(PoisonError::into_inner);
        *freezes = freezes.saturating_add(1);
        drop(freezes);
        let freeze = HoldRowFreeze(Arc::clone(self));
        if let Some(offers) = self.hold_advance_offers.get() {
            offers.withdraw();
        }
        freeze
    }

    /// Binds the source's hold advance offers once, at composition.
    pub(crate) fn bind_hold_advance_offers(
        &self,
        offers: riffdb_storage_redb::RedbHoldAdvanceOffers,
    ) {
        let _ = self.hold_advance_offers.set(offers);
    }

    /// Whether a proposal freeze is open.
    pub(crate) fn frozen(&self) -> bool {
        *self.freezes.lock().unwrap_or_else(PoisonError::into_inner) > 0
    }

    /// Admits a registered follower's open to advance its hold row, or
    /// answers `None` while a freeze is open, when the open is validated
    /// read-only instead. The admission lasts until the guard drops, after
    /// the acknowledgement committed or failed.
    pub(crate) fn admit_acknowledgement(&self) -> Option<AcknowledgementAdmission> {
        let freezes = self.freezes.lock().unwrap_or_else(PoisonError::into_inner);
        if *freezes > 0 {
            return None;
        }
        self.acknowledgements
            .send_modify(|admitted| *admitted = admitted.saturating_add(1));
        drop(freezes);
        Some(AcknowledgementAdmission(Arc::clone(&self.acknowledgements)))
    }

    /// Waits until every acknowledgement admitted before the freeze has
    /// finished, so none commits after `P`. Each is bounded by its own
    /// deadline; the caller bounds the wait.
    pub(crate) async fn drain_acknowledgements(&self) {
        let mut admitted = self.acknowledgements.subscribe();
        let _ = admitted.wait_for(|admitted| *admitted == 0).await;
    }
}

/// An open hold-row freeze; dropping it ends the freeze.
#[must_use = "the freeze ends when the guard drops"]
pub(crate) struct HoldRowFreeze(Arc<HoldRowGate>);

impl Drop for HoldRowFreeze {
    fn drop(&mut self) {
        let mut freezes = self
            .0
            .freezes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *freezes = freezes.saturating_sub(1);
    }
}

/// An acknowledgement admitted before any freeze; dropping it lets a
/// waiting freeze read `P`.
#[must_use = "the admission ends when the guard drops"]
pub(crate) struct AcknowledgementAdmission(Arc<tokio::sync::watch::Sender<usize>>);

impl Drop for AcknowledgementAdmission {
    fn drop(&mut self) {
        self.0
            .send_modify(|admitted| *admitted = admitted.saturating_sub(1));
    }
}

/// How a proposal's wait for `Held(C)` ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProposalWait {
    Held,
    Refused,
    Deadline,
    /// An operator's pause or abort.
    Interrupted,
}

#[cfg(test)]
#[path = "cutover_quorum_tests.rs"]
mod tests;
