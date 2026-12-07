//! Fixture-only lifecycle observation overrides for process-level projection
//! noninterference proofs (`ADR-0427` `OBL-0427-6`). Normal builds do not
//! compile this module.

use std::sync::OnceLock;

use riffdb_service::{ColumnarObservation, ProjectionStatusSnapshot};

type ColumnarProbe = dyn Fn(&str, ColumnarObservation) -> ColumnarObservation + Send + Sync;
type ProjectionStatusProbe =
    dyn Fn(ProjectionStatusSnapshot) -> ProjectionStatusSnapshot + Send + Sync;

static COLUMNAR_PROBE: OnceLock<Box<ColumnarProbe>> = OnceLock::new();
static PROJECTION_STATUS_PROBE: OnceLock<Box<ProjectionStatusProbe>> = OnceLock::new();

/// Installs one process fixture transform for `ColumnarProjectionPort::observe`
/// before starting the daemon.
pub fn install_columnar_lifecycle_probe(
    probe: impl Fn(&str, ColumnarObservation) -> ColumnarObservation + Send + Sync + 'static,
) -> bool {
    COLUMNAR_PROBE.set(Box::new(probe)).is_ok()
}

/// Installs one process fixture transform for `GetProjectionStatus` before
/// starting the daemon.
pub fn install_projection_status_probe(
    probe: impl Fn(ProjectionStatusSnapshot) -> ProjectionStatusSnapshot + Send + Sync + 'static,
) -> bool {
    PROJECTION_STATUS_PROBE.set(Box::new(probe)).is_ok()
}

pub(crate) fn apply_columnar(
    projection_name: &str,
    observation: ColumnarObservation,
) -> ColumnarObservation {
    match COLUMNAR_PROBE.get() {
        Some(probe) => probe(projection_name, observation),
        None => observation,
    }
}

pub(crate) fn apply_projection_status(
    snapshot: ProjectionStatusSnapshot,
) -> ProjectionStatusSnapshot {
    match PROJECTION_STATUS_PROBE.get() {
        Some(probe) => probe(snapshot),
        None => snapshot,
    }
}
