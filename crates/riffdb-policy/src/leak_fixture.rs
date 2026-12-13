//! Fixture-only leak-class injectors for `ADR-0428` decision 7.8 (`OBL-0428-10`).
//!
//! Compiled strictly under `#[cfg(feature = "test-fixtures")]`; shipped binaries
//! never include this module (`./scripts/check-shipped-binary-features`).
//!
//! Each injector is armed identically on both daemons of a differential pair
//! during `scripts/check-row-noninterference --self-test` and fires only when
//! hidden rows or hidden events are actually observed for the armed principal,
//! faithfully reintroducing one committed WP-1022 leak class so the gate proves
//! it detects the divergence.

use std::collections::BTreeSet;
use std::sync::Mutex;

use riffdb_types::ActorId;

use crate::PolicyScopedView;

/// One committed leak class from `tests/row_noninterference/leak_classes.toml`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum LeakClassFixtureV1 {
    /// WP-1022: hidden rows charged against read-state byte bounds.
    ReadStateBytes,
    /// WP-1022: hidden rows charged against visible row/target count bounds.
    CountBounds,
    /// WP-1022: hidden rows charged against write-set or export payload bounds.
    WriteSetBound,
    /// WP-1022: hidden vector rows alter vector inspection or evidence bounds.
    VectorEvidence,
    /// WP-1022: hidden cascade/target row answers AuthorizationDenied instead of uniform refusal.
    DeleteDenied,
    /// WP-1022: wide-key relationship lookup uses wrong partition prefix, causing InternalDefect/denial.
    PartitionWidth,
    /// WP-1022: protected event replay/tail leaks raw candidate upper fence in observed_upper.
    ReplayObservedUpper,
    /// WP-1022: missing read binding, policy defect, or absent optional field fails readiness.
    MissingBindingOrFieldReadiness,
}

impl LeakClassFixtureV1 {
    /// Parses the exact `injector` wire key from `leak_classes.toml`.
    #[must_use]
    pub fn from_wire_name(name: &str) -> Option<Self> {
        match name {
            "read_state_bytes" => Some(Self::ReadStateBytes),
            "count_bounds" => Some(Self::CountBounds),
            "write_set_bound" => Some(Self::WriteSetBound),
            "vector_evidence" => Some(Self::VectorEvidence),
            "delete_denied" => Some(Self::DeleteDenied),
            "partition_width" => Some(Self::PartitionWidth),
            "replay_observed_upper" => Some(Self::ReplayObservedUpper),
            "missing_binding_or_field_readiness" => Some(Self::MissingBindingOrFieldReadiness),
            _ => None,
        }
    }

    /// Stable wire key matching `tests/row_noninterference/leak_classes.toml`.
    #[must_use]
    pub const fn as_wire_name(self) -> &'static str {
        match self {
            Self::ReadStateBytes => "read_state_bytes",
            Self::CountBounds => "count_bounds",
            Self::WriteSetBound => "write_set_bound",
            Self::VectorEvidence => "vector_evidence",
            Self::DeleteDenied => "delete_denied",
            Self::PartitionWidth => "partition_width",
            Self::ReplayObservedUpper => "replay_observed_upper",
            Self::MissingBindingOrFieldReadiness => "missing_binding_or_field_readiness",
        }
    }
}

struct LeakFixtureState {
    armed: Option<(ActorId, LeakClassFixtureV1)>,
    hidden_denied_principals: BTreeSet<ActorId>,
    denied_row_count: u64,
    denied_row_bytes: u64,
}

static STATE: Mutex<LeakFixtureState> = Mutex::new(LeakFixtureState {
    armed: None,
    hidden_denied_principals: BTreeSet::new(),
    denied_row_count: 0,
    denied_row_bytes: 0,
});

/// Arms `leak` for `principal`, clearing any prior hidden-denial latch.
pub fn arm_leak_class(principal: ActorId, leak: LeakClassFixtureV1) {
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.armed = Some((principal, leak));
    guard.hidden_denied_principals.clear();
    guard.denied_row_count = 0;
    guard.denied_row_bytes = 0;
}

/// Disarms any active leak injector and clears latches.
pub fn disarm_leak_class() -> bool {
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.hidden_denied_principals.clear();
    guard.denied_row_count = 0;
    guard.denied_row_bytes = 0;
    guard.armed.take().is_some()
}

/// Returns whether `leak` is currently armed for `principal`.
#[must_use]
pub fn is_armed(principal: &ActorId, leak: LeakClassFixtureV1) -> bool {
    let guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    matches!(
        guard.armed.as_ref(),
        Some((armed_principal, armed_leak))
            if armed_principal == principal && *armed_leak == leak
    )
}

/// Returns whether `leak` is currently armed for the principal governing `view`.
#[must_use]
pub fn is_armed_for_view(view: &PolicyScopedView, leak: LeakClassFixtureV1) -> bool {
    view.principal_id()
        .is_some_and(|principal| is_armed(principal, leak))
}

/// Records that a row policy evaluation denied a hidden row for `principal`
/// while an injector was armed.
pub fn note_hidden_row_denied(principal: &ActorId) {
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if matches!(guard.armed.as_ref(), Some((armed_principal, _)) if armed_principal == principal) {
        guard.hidden_denied_principals.insert(principal.clone());
    }
}

/// Consumes whether a hidden row was denied for `principal` since the previous
/// check or arm.
#[must_use]
pub fn take_hidden_row_denied(principal: &ActorId) -> bool {
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.hidden_denied_principals.remove(principal)
}

/// Accumulates `bytes` from a denied hidden row under `ReadStateBytes` and
/// returns the new total denied byte count for the armed principal.
#[must_use]
pub fn charge_denied_row_bytes(view: &PolicyScopedView, bytes: u64) -> u64 {
    let Some(principal) = view.principal_id() else {
        return 0;
    };
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if matches!(
        guard.armed.as_ref(),
        Some((armed_principal, LeakClassFixtureV1::ReadStateBytes)) if armed_principal == principal
    ) {
        guard.denied_row_bytes = guard.denied_row_bytes.saturating_add(bytes);
        guard.denied_row_bytes
    } else {
        0
    }
}

/// Increments the denied hidden-row counter under `CountBounds` and returns
/// the new total denied row count for the armed principal.
#[must_use]
pub fn charge_denied_row_count(view: &PolicyScopedView) -> u64 {
    let Some(principal) = view.principal_id() else {
        return 0;
    };
    let mut guard = STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if matches!(
        guard.armed.as_ref(),
        Some((armed_principal, LeakClassFixtureV1::CountBounds)) if armed_principal == principal
    ) {
        guard.denied_row_count = guard.denied_row_count.saturating_add(1);
        guard.denied_row_count
    } else {
        0
    }
}
