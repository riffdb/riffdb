//! Fixture-only lowered hidden-work ceilings for `ADR-0428` decision 7.6.
//!
//! Compiled strictly under `#[cfg(feature = "test-fixtures")]`; shipped binaries
//! never include this module (`./scripts/check-shipped-binary-features`).
//!
//! CI runs the differential noninterference gate with lowered ceilings so
//! populations reach every ceiling cheaply; `release-poc` runs with these
//! overrides unset (`0`) so the real production ceilings are exercised.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

static QUERY_HIDDEN_CEILING: AtomicU64 = AtomicU64::new(0);
static EVENT_HIDDEN_CEILING: AtomicU64 = AtomicU64::new(0);
static PROJECTED_HIDDEN_CEILING: AtomicUsize = AtomicUsize::new(0);
static VECTOR_HIDDEN_CEILING: AtomicUsize = AtomicUsize::new(0);
static EXPORT_HIDDEN_CEILING: AtomicUsize = AtomicUsize::new(0);

/// Sets an optional lowered query/dependent hidden-work ceiling (`None` uses production default).
pub fn set_query_hidden_ceiling(ceiling: Option<u64>) {
    QUERY_HIDDEN_CEILING.store(ceiling.unwrap_or(0), Ordering::Release);
}

/// Sets an optional lowered event replay/tail/consumer hidden-work ceiling.
pub fn set_event_hidden_ceiling(ceiling: Option<u16>) {
    EVENT_HIDDEN_CEILING.store(ceiling.map_or(0, u64::from), Ordering::Release);
}

/// Sets an optional lowered projected-admission hidden-work ceiling.
pub fn set_projected_hidden_ceiling(ceiling: Option<usize>) {
    PROJECTED_HIDDEN_CEILING.store(ceiling.unwrap_or(0), Ordering::Release);
}

/// Sets an optional lowered vector-inspection hidden-work ceiling.
pub fn set_vector_hidden_ceiling(ceiling: Option<usize>) {
    VECTOR_HIDDEN_CEILING.store(ceiling.unwrap_or(0), Ordering::Release);
}

/// Sets an optional lowered application-export hidden-work ceiling.
pub fn set_export_hidden_ceiling(ceiling: Option<usize>) {
    EXPORT_HIDDEN_CEILING.store(ceiling.unwrap_or(0), Ordering::Release);
}

/// Clears all lowered-ceiling overrides back to production constants.
pub fn reset_all_ceilings() {
    set_query_hidden_ceiling(None);
    set_event_hidden_ceiling(None);
    set_projected_hidden_ceiling(None);
    set_vector_hidden_ceiling(None);
    set_export_hidden_ceiling(None);
}

/// Effective query/dependent hidden-work ceiling.
#[must_use]
pub fn effective_query_hidden_ceiling(default: u64) -> u64 {
    let configured = QUERY_HIDDEN_CEILING.load(Ordering::Acquire);
    if configured == 0 {
        default
    } else {
        configured.min(default)
    }
}

/// Effective event replay/tail/consumer hidden-work ceiling.
#[must_use]
pub fn effective_event_hidden_ceiling(default: u16) -> u16 {
    let configured = EVENT_HIDDEN_CEILING.load(Ordering::Acquire);
    if configured == 0 {
        default
    } else {
        u16::try_from(configured).unwrap_or(default).min(default)
    }
}

/// Effective projected-admission hidden-work ceiling.
#[must_use]
pub fn effective_projected_hidden_ceiling(default: usize) -> usize {
    let configured = PROJECTED_HIDDEN_CEILING.load(Ordering::Acquire);
    if configured == 0 {
        default
    } else {
        configured.min(default)
    }
}

/// Effective vector-inspection hidden-work ceiling.
#[must_use]
pub fn effective_vector_hidden_ceiling(default: usize) -> usize {
    let configured = VECTOR_HIDDEN_CEILING.load(Ordering::Acquire);
    if configured == 0 {
        default
    } else {
        configured.min(default)
    }
}

/// Effective application-export hidden-work ceiling.
#[must_use]
pub fn effective_export_hidden_ceiling(default: usize) -> usize {
    let configured = EXPORT_HIDDEN_CEILING.load(Ordering::Acquire);
    if configured == 0 {
        default
    } else {
        configured.min(default)
    }
}
