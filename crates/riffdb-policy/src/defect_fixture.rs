//! Fixture-only row-policy defect injection for ADR-0428's daemon proofs.
//!
//! A test daemon arms one defect for one caller principal; the next row
//! decision that principal reaches answers that defect exactly once, the way a
//! real policy integrity fault or relationship-plan defect would. Shipped
//! binaries never compile this module (`test-fixtures` only), and because the
//! trigger is scoped to a principal, background workers acting for other
//! principals cannot consume it.

use std::sync::Mutex;

use riffdb_types::ActorId;

/// The defect a row decision answers once for the armed principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowPolicyDefectFixtureV1 {
    /// A decision method answers a policy integrity verdict.
    Integrity,
    /// A relationship-lookup derivation answers an invalid relationship plan.
    PlanDefect,
}

static ARMED: Mutex<Option<(ActorId, RowPolicyDefectFixtureV1)>> = Mutex::new(None);

/// Arms `defect` for the next matching row decision made for `principal`,
/// replacing any defect still armed.
pub fn arm_row_policy_defect(principal: ActorId, defect: RowPolicyDefectFixtureV1) {
    *ARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((principal, defect));
}

/// Clears an armed defect, reporting whether one was still armed.
pub fn disarm_row_policy_defect() -> bool {
    ARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .is_some()
}

/// Consumes the armed defect when it matches `principal` and `defect`.
pub(crate) fn fires(principal: &ActorId, defect: RowPolicyDefectFixtureV1) -> bool {
    let mut armed = ARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if armed
        .as_ref()
        .is_some_and(|(armed_principal, armed_defect)| {
            armed_principal == principal && *armed_defect == defect
        })
    {
        *armed = None;
        true
    } else {
        false
    }
}
