// req: REP-003
use super::*;
use std::sync::{Arc, Mutex};
use tracing_subscriber::layer::SubscriberExt as _;

/// Every `RDB-LOG-0309`/`RDB-LOG-0310` record: its code and attributes.
#[derive(Clone, Default)]
struct Records(Arc<Mutex<Vec<(String, serde_json::Value)>>>);
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Records {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        #[derive(Default)]
        struct Fields(Option<String>, Option<String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                match field.name() {
                    "event_code" => self.0 = Some(value.to_owned()),
                    "attributes_json" => self.1 = Some(value.to_owned()),
                    _ => {}
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let Fields(Some(code), Some(attributes)) = fields
            && (code == "RDB-LOG-0309" || code == "RDB-LOG-0310")
        {
            self.0
                .lock()
                .unwrap()
                .push((code, serde_json::from_str(&attributes).unwrap()));
        }
    }
}
impl Records {
    fn take(&self) -> Vec<(String, serde_json::Value)> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

const PERIOD: Duration = Duration::from_secs(20);

fn unavailable() -> ReplicationFailure {
    ReplicationFailure::Source(ReplicationStreamErrorV3::Unavailable)
}

// A refusal shorter than the stall period writes nothing and leaves health
// alone; once it has lasted the period one warning names its reason, and
// repeats of the same reason wait a minute. The first accepted attempt
// writes one recovery record; one with no reported stall writes none.
// req: REP-003
#[tokio::test(start_paused = true)]
async fn a_refusal_is_reported_after_the_stall_period_rate_limited_and_recovered_once() {
    let records = Records::default();
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    let mut monitor = SourceRefusalMonitor::with_period(PERIOD);
    assert!(!monitor.refused(unavailable()));
    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    assert!(!monitor.refused(unavailable()), "inside the period");
    monitor.accepted();
    assert!(records.take().is_empty(), "a short refusal writes nothing");

    assert!(!monitor.refused(unavailable()));
    tokio::time::advance(PERIOD).await;
    assert!(monitor.refused(unavailable()), "the stall degrades health");
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, "RDB-LOG-0309");
    assert_eq!(
        reported[0].1,
        serde_json::json!({
            "reason": "unavailable",
            "refusing_for_ms": 20_000,
            "retry": true,
            "fix": "check_that_the_source_has_a_deployed_contract_and_serves_replication",
        }),
        "only the closed reason, durations and fix"
    );
    tokio::time::advance(REPEAT_INTERVAL - Duration::from_secs(1)).await;
    assert!(monitor.refused(unavailable()));
    assert!(records.take().is_empty(), "the same reason waits a minute");
    // Another reason in the same stall is reported at once.
    assert!(monitor.refused(ReplicationFailure::Unavailable));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].1["reason"], "transport_unavailable");
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(monitor.refused(unavailable()));
    assert_eq!(records.take().len(), 1, "a minute later it repeats");

    assert!(monitor.stall_reported());
    tokio::time::advance(Duration::from_secs(1)).await;
    monitor.accepted();
    let recovered = records.take();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].0, "RDB-LOG-0310");
    assert_eq!(
        recovered[0].1,
        serde_json::json!({"reason": "unavailable", "refused_for_ms": 81_000})
    );
    monitor.accepted();
    assert!(records.take().is_empty(), "one recovery record");
    assert!(!monitor.stall_reported());
}

// A member with a store that a control-plane source keeps refusing as not a
// member (`NOT_MEMBER`, CPC-024) retries, and once the refusals last the
// stall period one `RDB-LOG-0309` warning names `not_member` with its fix;
// `NOT_DESIGNEE` (ADR-0414 Amendment 3) is reported the same way under its
// own reason.
// req: REP-003, CPC-024
#[tokio::test(start_paused = true)]
async fn a_not_member_stall_is_reported_with_its_reason() {
    let records = Records::default();
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    let mut monitor = SourceRefusalMonitor::with_period(PERIOD);
    assert!(!monitor.refused(ReplicationFailure::NotMember));
    tokio::time::advance(PERIOD).await;
    assert!(monitor.refused(ReplicationFailure::NotMember));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, "RDB-LOG-0309");
    assert_eq!(
        reported[0].1,
        serde_json::json!({
            "reason": "not_member",
            "refusing_for_ms": 20_000,
            "retry": true,
            "fix": "check_cluster_status_that_this_node_is_a_member_or_learner",
        })
    );
    assert!(monitor.refused(ReplicationFailure::NotDesignee(std::num::NonZeroU64::MIN)));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].1["reason"], "not_designee");
    assert_eq!(reported[0].1["retry"], true);
    // Neither is terminal: the worker retries both (`transient`).
    assert!(!monitor.refused_terminally(ReplicationFailure::NotMember));
    assert!(
        !monitor.refused_terminally(ReplicationFailure::NotDesignee(std::num::NonZeroU64::MIN))
    );
    assert!(records.take().is_empty());
}

// Every typed refusal of the protocol, and the transport, has its own
// reason and fix token, all of them bounded snake-case tokens.
// req: REP-003
#[test]
fn every_refusal_has_its_own_reason() {
    use ReplicationStreamErrorV3 as E;
    let failures = [
        ReplicationFailure::Unavailable,
        ReplicationFailure::AuthorizationDenied,
        ReplicationFailure::Source(E::Unavailable),
        ReplicationFailure::Source(E::ForeignLineage),
        ReplicationFailure::Source(E::StaleEpoch),
        ReplicationFailure::Source(E::HistoryPruned),
        ReplicationFailure::Source(E::UnsupportedFormat),
        ReplicationFailure::Source(E::UnsupportedCatalog),
        ReplicationFailure::Source(E::UnsupportedBounds),
        ReplicationFailure::Source(E::InvalidPosition),
        ReplicationFailure::Source(E::CorruptHistory),
        ReplicationFailure::NotMember,
        ReplicationFailure::NotDesignee(std::num::NonZeroU64::MIN),
        ReplicationFailure::BootstrapNotPermitted,
        ReplicationFailure::BehindForkAnchor,
        ReplicationFailure::TruncateSuffix,
        ReplicationFailure::HistoryDiverged,
    ];
    assert_eq!(failures.len(), REASONS);
    let mut names = std::collections::BTreeSet::new();
    let mut indexes = std::collections::BTreeSet::new();
    for failure in failures {
        let reason = SourceRefusalReason::of(failure);
        for token in [reason.as_str(), reason.fix()] {
            assert!(
                token.len() <= 96
                    && token
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte == b'_'),
                "{token}"
            );
        }
        assert!(names.insert(reason.as_str()), "{failure:?}");
        assert!(indexes.insert(reason.index()), "{failure:?}");
    }
    assert_eq!(indexes.last(), Some(&(REASONS - 1)));
}

// A terminal authorization refusal is reported at once with `retry=false`;
// other terminal refusals keep their own reporting.
// req: REP-003
#[tokio::test(start_paused = true)]
async fn a_terminal_authorization_refusal_is_reported_at_once_without_retry() {
    let records = Records::default();
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    let mut monitor = SourceRefusalMonitor::with_period(PERIOD);
    assert!(!monitor.refused_terminally(ReplicationFailure::Source(
        ReplicationStreamErrorV3::ForeignLineage
    )));
    assert!(records.take().is_empty());
    assert!(monitor.refused_terminally(ReplicationFailure::AuthorizationDenied));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, "RDB-LOG-0309");
    assert_eq!(
        reported[0].1,
        serde_json::json!({
            "reason": "authorization_denied",
            "refusing_for_ms": 0,
            "retry": false,
            "fix": "grant_the_follower_credential_replicate_changelog_on_the_source",
        })
    );
    // Protocol-revision and catalog refusals are also reported at once with
    // `retry=false` and the matching-release fix (ADR-0380 decision 19, REP-010).
    for (failure, expected_reason) in [
        (
            ReplicationFailure::Source(ReplicationStreamErrorV3::UnsupportedFormat),
            "unsupported_format",
        ),
        (
            ReplicationFailure::Source(ReplicationStreamErrorV3::UnsupportedCatalog),
            "unsupported_catalog",
        ),
    ] {
        assert!(monitor.refused_terminally(failure));
        let reported = records.take();
        assert_eq!(reported.len(), 1);
        assert_eq!(reported[0].0, "RDB-LOG-0309");
        assert_eq!(
            reported[0].1,
            serde_json::json!({
                "reason": expected_reason,
                "refusing_for_ms": 0,
                "retry": false,
                "fix": "run_the_same_release_on_the_follower_and_its_source",
            })
        );
    }
    monitor.accepted();
    assert!(
        records.take().is_empty(),
        "no recovery follows a terminal refusal"
    );
}

// ADR-0410 Amendment 3 decision 6: a bootstrap refused as not permitted is
// terminal and reported at once with `retry=false` and its fix.
// req: CPC-029
#[tokio::test(start_paused = true)]
async fn a_bootstrap_not_permitted_is_reported_at_once_without_retry() {
    let records = Records::default();
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    let mut monitor = SourceRefusalMonitor::with_period(PERIOD);
    assert!(monitor.refused_terminally(ReplicationFailure::BootstrapNotPermitted));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, "RDB-LOG-0309");
    assert_eq!(
        reported[0].1,
        serde_json::json!({
            "reason": "bootstrap_not_permitted",
            "refusing_for_ms": 0,
            "retry": false,
            "fix": "remove_this_member_and_add_it_again_its_store_was_lost_or_replaced",
        })
    );
}

// ADR-0410 Amendment 5 decision 3: behind a `Fork` designee's anchor is
// reported at once with `retry=false` and its fix; the rebuilt member's first
// accepted stream, in a later monitor of the same process, writes one
// `RDB-LOG-0310`. A control-plane member's foreign lineage is terminal and
// reported at once.
// req: CPC-029
#[tokio::test(start_paused = true)]
async fn behind_the_fork_anchor_is_reported_at_once_and_recovered_after_the_rebuild() {
    let records = Records::default();
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    let mut monitor = SourceRefusalMonitor::with_period(PERIOD);
    assert!(monitor.refused_terminally(ReplicationFailure::BehindForkAnchor));
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, "RDB-LOG-0309");
    assert_eq!(
        reported[0].1,
        serde_json::json!({
            "reason": "behind_fork_anchor",
            "refusing_for_ms": 0,
            "retry": false,
            "fix": "check_cluster_status_for_the_rebuild_from_the_designee",
        })
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut rebuilt = SourceRefusalMonitor::with_period(PERIOD);
    rebuilt.accepted();
    SourceRefusalMonitor::reattached();
    let recovered = records.take();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].0, "RDB-LOG-0310");
    assert_eq!(
        recovered[0].1,
        serde_json::json!({"reason": "behind_fork_anchor", "refused_for_ms": 3_000})
    );
    SourceRefusalMonitor::reattached();
    assert!(records.take().is_empty(), "one recovery record");

    assert!(rebuilt.refused_as_foreign());
    let reported = records.take();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].1["reason"], "foreign_lineage");
    assert_eq!(reported[0].1["retry"], false);
}
