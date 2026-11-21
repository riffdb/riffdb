#![forbid(unsafe_code)]
//! The tolerated legacy query tool-name skip (`F-166`) has its own bounded
//! counter and is never recorded as an integrity failure.
use std::sync::Arc;

use riffdb_errors::{IncidentIdSource, IncidentIdSourceError};
use riffdb_observability::{
    MAX_TRACE_RECORDS, MetricSample, Observability, ServiceTelemetry, ServiceTelemetryEvent,
};
use riffdb_types::{IncidentId, ServiceOperationV1};

struct UnusedIncidentSource;

impl IncidentIdSource for UnusedIncidentSource {
    fn next_incident_id(&self) -> Result<IncidentId, IncidentIdSourceError> {
        Err(IncidentIdSourceError)
    }
}

fn service_events(samples: &[MetricSample], kind: &str) -> Vec<u64> {
    samples
        .iter()
        .filter(|sample| {
            sample.name == "riffdb_service_events_total"
                && sample
                    .labels
                    .iter()
                    .flatten()
                    .any(|label| label.key == "kind" && label.value == kind)
        })
        .map(|sample| sample.value)
        .collect()
}

// req: MCP-001
#[test]
fn legacy_query_tool_skip_is_one_unlabelled_counter_and_not_an_integrity_failure() {
    let observability = Observability::new(Arc::new(UnusedIncidentSource), MAX_TRACE_RECORDS)
        .expect("observability");
    let before = observability.metrics().snapshot();
    assert_eq!(
        service_events(&before, "legacy_query_tools_skipped"),
        [0],
        "the skip is exactly one series, with no operation or module label"
    );

    for _ in 0..2 {
        ServiceTelemetry::record(
            &observability,
            ServiceTelemetryEvent::LegacyQueryToolsSkipped,
        );
    }
    let after = observability.metrics().snapshot();
    assert_eq!(service_events(&after, "legacy_query_tools_skipped"), [2]);
    assert!(
        service_events(&after, "internal_integrity")
            .iter()
            .all(|value| *value == 0),
        "a tolerated skip must not count as an integrity failure"
    );
    assert_eq!(observability.incident_snapshot(), Vec::new());
    assert!(
        observability.traces().snapshot().is_empty(),
        "a tolerated skip retains no trace record"
    );

    // The integrity event is still its own, per-operation series.
    ServiceTelemetry::record(
        &observability,
        ServiceTelemetryEvent::InternalIntegrity {
            operation: ServiceOperationV1::DiscoverCommandTools,
        },
    );
    let integrity = observability.metrics().snapshot();
    assert_eq!(
        service_events(&integrity, "internal_integrity")
            .iter()
            .sum::<u64>(),
        1
    );
    assert_eq!(
        service_events(&integrity, "legacy_query_tools_skipped"),
        [2]
    );
}
