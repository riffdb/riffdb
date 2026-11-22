//! Evidence for a dedicated process-test executable, absent in normal builds.

use std::sync::OnceLock;

static PROBE: OnceLock<fn()> = OnceLock::new();

/// Installs one test observer before starting a dedicated follower daemon.
///
/// It runs each time an authoritative query has registered a still-unsatisfied
/// wait for the local application head, immediately before it parks. It grants
/// no authority and supplies no input to the read. The normal daemon never
/// installs a probe.
#[doc(hidden)]
pub fn install_application_head_wait_probe(observer: fn()) -> bool {
    PROBE.set(observer).is_ok()
}

pub(super) fn observe() {
    if let Some(observer) = PROBE.get() {
        observer();
    }
}
