//! A follower's report of a replication source that keeps refusing it
//! (`RDB-LOG-0309`, its recovery `RDB-LOG-0310`).
//!
//! Every retried refusal starts, or continues, one refusal period. Once it
//! has lasted [`STALL_PERIOD`] the follower writes one warning naming the
//! typed refusal, repeated at most once per [`REPEAT_INTERVAL`] for each
//! reason while the refusals last, and the caller degrades its replication
//! health. The first accepted attempt after a reported stall writes one
//! recovery record. A refusal shorter than the period writes nothing. An
//! authorization refusal after bootstrap stays terminal: it is reported at
//! once with `retry=false` and is not retried.
//!
//! The records carry only the closed reason and durations: no endpoint,
//! address, credential, hold or lineage.

use riffdb_commit::seam_ports::{self, SeamInstant as Instant};
use riffdb_service::{ReplicationFailure, ReplicationStreamErrorV3};
use std::time::Duration;

/// How long a refusal lasts before it is reported. Twenty seconds outlasts
/// the planned interruptions a healthy follower rides through without an
/// operator (a source restart's reopen, a promotion or switchover, the
/// 3 s cutover park ceiling), so they stay silent, while a source that
/// cannot serve the follower at all is named well inside a minute. The
/// worker's doubling backoff reaches 16 s at its seventh retry, so the
/// warning follows the first refused attempt at or past 20 s: at most about
/// 32 s after the refusals began.
pub(crate) const STALL_PERIOD: Duration = Duration::from_secs(20);

/// The least interval between two warnings for the same reason.
pub(crate) const REPEAT_INTERVAL: Duration = Duration::from_secs(60);

/// Why the source refused the follower: one value per typed refusal of the
/// replication protocol (`ReplicationRefusal`) and one for the transport.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SourceRefusalReason {
    /// No typed refusal: the connection failed, timed out or the transport
    /// answered without serving the stream.
    TransportUnavailable,
    AuthorizationDenied,
    Unavailable,
    ForeignLineage,
    StaleEpoch,
    HistoryPruned,
    UnsupportedFormat,
    UnsupportedCatalog,
    UnsupportedBounds,
    InvalidPosition,
    CorruptHistory,
    /// A control-plane source whose applied membership does not record this
    /// node's hold (CPC-024); retried, since a learner's hold becomes a
    /// member's once the primary applies the entry recording it.
    NotMember,
    /// A control-plane member that is not the designee (ADR-0414 Amendment
    /// 3); retried against the member the applied designation names.
    NotDesignee,
    /// A bootstrap of a registration that has acknowledged past its anchor
    /// (ADR-0410 Amendment 3 decision 6); terminal, never retried.
    BootstrapNotPermitted,
    /// A control-plane member behind a `Fork` designee's anchor (ADR-0410
    /// Amendment 5 decision 3); not retried: the member rebuilds from the
    /// designee.
    BehindForkAnchor,
    /// A control-plane member past a `Fork` designee's fork point, whose
    /// suffix receipt the designee committed (ADR-0410 Amendment 8 decision
    /// 5); not retried: the member discards the receipt's range.
    TruncateSuffix,
    /// A control-plane member past a `Fork` designee's fork point that no
    /// receipt covers (ADR-0410 Amendment 8 decision 5): it keeps its data
    /// and reopens with bounded backoff.
    HistoryDiverged,
}

/// Distinct reasons, the size of the per-reason repeat table.
const REASONS: usize = 17;

impl SourceRefusalReason {
    /// The reason of `failure`. Exhaustive over both closed enums, so a new
    /// refusal must be given a reason before it compiles.
    pub(crate) const fn of(failure: ReplicationFailure) -> Self {
        match failure {
            ReplicationFailure::AuthorizationDenied => Self::AuthorizationDenied,
            ReplicationFailure::Unavailable => Self::TransportUnavailable,
            ReplicationFailure::NotMember => Self::NotMember,
            ReplicationFailure::NotDesignee(_) => Self::NotDesignee,
            ReplicationFailure::BootstrapNotPermitted => Self::BootstrapNotPermitted,
            ReplicationFailure::BehindForkAnchor => Self::BehindForkAnchor,
            ReplicationFailure::TruncateSuffix => Self::TruncateSuffix,
            ReplicationFailure::HistoryDiverged => Self::HistoryDiverged,
            ReplicationFailure::Source(source) => match source {
                ReplicationStreamErrorV3::ForeignLineage => Self::ForeignLineage,
                ReplicationStreamErrorV3::StaleEpoch => Self::StaleEpoch,
                ReplicationStreamErrorV3::HistoryPruned => Self::HistoryPruned,
                ReplicationStreamErrorV3::UnsupportedFormat => Self::UnsupportedFormat,
                ReplicationStreamErrorV3::UnsupportedCatalog => Self::UnsupportedCatalog,
                ReplicationStreamErrorV3::UnsupportedBounds => Self::UnsupportedBounds,
                ReplicationStreamErrorV3::InvalidPosition => Self::InvalidPosition,
                ReplicationStreamErrorV3::CorruptHistory => Self::CorruptHistory,
                ReplicationStreamErrorV3::Unavailable => Self::Unavailable,
            },
        }
    }

    /// The record's `reason`: the refusal's protocol name in snake case.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::TransportUnavailable => "transport_unavailable",
            Self::AuthorizationDenied => "authorization_denied",
            Self::Unavailable => "unavailable",
            Self::ForeignLineage => "foreign_lineage",
            Self::StaleEpoch => "stale_epoch",
            Self::HistoryPruned => "history_pruned",
            Self::UnsupportedFormat => "unsupported_format",
            Self::UnsupportedCatalog => "unsupported_catalog",
            Self::UnsupportedBounds => "unsupported_bounds",
            Self::InvalidPosition => "invalid_position",
            Self::CorruptHistory => "corrupt_history",
            Self::NotMember => "not_member",
            Self::NotDesignee => "not_designee",
            Self::BootstrapNotPermitted => "bootstrap_not_permitted",
            Self::BehindForkAnchor => "behind_fork_anchor",
            Self::TruncateSuffix => "truncate_suffix",
            Self::HistoryDiverged => "history_diverged",
        }
    }

    /// The record's `fix`: the operator's next check, by reason.
    pub(crate) const fn fix(self) -> &'static str {
        match self {
            Self::TransportUnavailable => {
                "check_that_the_source_runs_and_its_endpoint_and_trust_root_are_reachable"
            }
            Self::AuthorizationDenied => {
                "grant_the_follower_credential_replicate_changelog_on_the_source"
            }
            Self::Unavailable => {
                "check_that_the_source_has_a_deployed_contract_and_serves_replication"
            }
            Self::StaleEpoch => {
                "check_that_the_source_is_the_current_designated_primary_and_reachable"
            }
            Self::ForeignLineage | Self::HistoryPruned | Self::InvalidPosition => {
                "check_the_follower_source_configuration_or_bootstrap_the_follower_again"
            }
            Self::UnsupportedFormat | Self::UnsupportedCatalog | Self::UnsupportedBounds => {
                "run_the_same_release_on_the_follower_and_its_source"
            }
            Self::CorruptHistory => "inspect_the_source_and_bootstrap_the_follower_again",
            Self::NotMember => "check_cluster_status_that_this_node_is_a_member_or_learner",
            Self::NotDesignee => "check_cluster_status_that_the_cluster_has_a_designated_primary",
            Self::BootstrapNotPermitted => {
                "remove_this_member_and_add_it_again_its_store_was_lost_or_replaced"
            }
            Self::BehindForkAnchor | Self::TruncateSuffix => {
                "check_cluster_status_for_the_rebuild_from_the_designee"
            }
            Self::HistoryDiverged => {
                "check_cluster_status_this_member_holds_writes_the_designee_does_not"
            }
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::TransportUnavailable => 0,
            Self::AuthorizationDenied => 1,
            Self::Unavailable => 2,
            Self::ForeignLineage => 3,
            Self::StaleEpoch => 4,
            Self::HistoryPruned => 5,
            Self::UnsupportedFormat => 6,
            Self::UnsupportedCatalog => 7,
            Self::UnsupportedBounds => 8,
            Self::InvalidPosition => 9,
            Self::CorruptHistory => 10,
            Self::NotMember => 11,
            Self::NotDesignee => 12,
            Self::BootstrapNotPermitted => 13,
            Self::BehindForkAnchor => 14,
            Self::TruncateSuffix => 15,
            Self::HistoryDiverged => 16,
        }
    }
}

/// One follower's refusal period and its rate-limited reports.
#[derive(Debug)]
pub(crate) struct SourceRefusalMonitor {
    period: Duration,
    /// The start of the current refusal period, if one is open.
    since: Option<Instant>,
    /// The reason last reported in this period, once one was.
    reported: Option<SourceRefusalReason>,
    /// When each reason was last reported, across periods.
    warned: [Option<Instant>; REASONS],
}

impl SourceRefusalMonitor {
    pub(crate) fn new() -> Self {
        Self::with_period(configured_period())
    }

    pub(crate) const fn with_period(period: Duration) -> Self {
        Self {
            period,
            since: None,
            reported: None,
            warned: [None; REASONS],
        }
    }

    /// Records a refused attempt that will be retried. Answers whether the
    /// refusal has lasted the stall period, so the follower's replication
    /// health is degraded; writes `RDB-LOG-0309` when it is due.
    pub(crate) fn refused(&mut self, failure: ReplicationFailure) -> bool {
        let now = seam_ports::now();
        let since = *self.since.get_or_insert(now);
        let lasted = now.saturating_duration_since(since);
        if lasted < self.period {
            return false;
        }
        let reason = SourceRefusalReason::of(failure);
        let slot = &mut self.warned[reason.index()];
        if slot.is_none_or(|last| now.saturating_duration_since(last) >= REPEAT_INTERVAL) {
            *slot = Some(now);
            self.reported = Some(reason);
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::FollowerSourceRefusing {
                    reason,
                    refusing_for: lasted,
                    retry: true,
                },
            );
        }
        true
    }

    /// Records a refusal that ends the follower's stream for good. An
    /// authorization refusal, a bootstrap refused as not permitted (ADR-0410
    /// Amendment 3 decision 6), an open answered behind a `Fork` anchor
    /// (Amendment 5 decision 3), and a protocol-revision or catalog mismatch
    /// (`UnsupportedFormat` / `UnsupportedCatalog`, ADR-0380 decision 19,
    /// REP-010) are reported at once (`RDB-LOG-0309`, `retry=false`) and
    /// answer `true`, so the caller degrades replication health; other
    /// terminal refusals keep their own reporting. The member behind a `Fork`
    /// anchor rebuilds without an operator step, so its first accepted attempt
    /// afterwards, in any generation of this process, writes `RDB-LOG-0310`.
    pub(crate) fn refused_terminally(&mut self, failure: ReplicationFailure) -> bool {
        let reason = SourceRefusalReason::of(failure);
        if !matches!(
            reason,
            SourceRefusalReason::AuthorizationDenied
                | SourceRefusalReason::BootstrapNotPermitted
                | SourceRefusalReason::BehindForkAnchor
                | SourceRefusalReason::UnsupportedFormat
                | SourceRefusalReason::UnsupportedCatalog
        ) {
            return false;
        }
        self.report_terminal(reason)
    }

    /// Records a control-plane member's foreign lineage (ADR-0410 Amendment 5
    /// decision 3): terminal, reported at once (`RDB-LOG-0309`,
    /// `retry=false`). Answers `true`.
    pub(crate) fn refused_as_foreign(&mut self) -> bool {
        self.report_terminal(SourceRefusalReason::ForeignLineage)
    }

    fn report_terminal(&mut self, reason: SourceRefusalReason) -> bool {
        let now = seam_ports::now();
        let since = self.since.take().unwrap_or(now);
        self.reported = None;
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::FollowerSourceRefusing {
                reason,
                refusing_for: now.saturating_duration_since(since),
                retry: false,
            },
        );
        if reason == SourceRefusalReason::BehindForkAnchor {
            let state = crate::seam_node_state::current_database();
            *state
                .follower_refusal
                .rebuilding_since
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(since);
        }
        true
    }

    /// Records an attached follower's accepted stream after a rebuild: if
    /// this process reported its store behind a `Fork` anchor, writes
    /// `RDB-LOG-0310` once for it (ADR-0410 Amendment 5 decision 3).
    pub(crate) fn reattached() {
        let state = crate::seam_node_state::current_database();
        let rebuilt = state
            .follower_refusal
            .rebuilding_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(since) = rebuilt {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::FollowerSourceAccepted {
                    reason: SourceRefusalReason::BehindForkAnchor,
                    refused_for: seam_ports::now().saturating_duration_since(since),
                },
            );
        }
    }

    /// Records an accepted attempt: ends the refusal period, and writes
    /// `RDB-LOG-0310` once if its refusal was reported.
    pub(crate) fn accepted(&mut self) {
        let Some(since) = self.since.take() else {
            return;
        };
        if let Some(reason) = self.reported.take() {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::FollowerSourceAccepted {
                    reason,
                    refused_for: seam_ports::now().saturating_duration_since(since),
                },
            );
        }
    }

    /// Whether a refusal period is open and has been reported.
    #[cfg(test)]
    pub(crate) const fn stall_reported(&self) -> bool {
        self.reported.is_some()
    }
}

/// Per-node rebuild refusal timestamp (outlives one monitor across follower
/// generation restart).
pub(crate) struct State {
    rebuilding_since: std::sync::Mutex<Option<Instant>>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            rebuilding_since: std::sync::Mutex::new(None),
        }
    }
}

/// [`STALL_PERIOD`], or a test daemon's `RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS`.
fn configured_period() -> Duration {
    #[cfg(feature = "test-fixtures")]
    if let Some(milliseconds) = std::env::var("RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        return Duration::from_millis(milliseconds);
    }
    STALL_PERIOD
}

#[cfg(test)]
#[path = "replication_follower_refusal_tests.rs"]
mod tests;
