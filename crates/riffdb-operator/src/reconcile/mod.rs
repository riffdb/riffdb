//! Declarative Kubernetes reconcilers for RiffDB custom resources (`ADR-0443`).

pub mod backup;
pub mod database;
pub mod deprovision;
pub mod endpoints;
pub mod network;
pub mod raft;
pub mod replacement;
pub mod restore;
pub mod scheduled_backup;
pub mod standalone;
pub mod upgrade;

#[cfg(test)]
mod wp1044_tests;
#[cfg(test)]
mod wp1045_tests;
#[cfg(test)]
mod wp1046_tests;
#[cfg(test)]
mod wp1047_tests;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};

use crate::ports::Clock;

/// Builds a standard Kubernetes status `Condition`.
#[must_use]
pub fn make_condition(
    clock: &dyn Clock,
    condition_type: &str,
    status: bool,
    reason: &str,
    message: impl Into<String>,
    observed_generation: Option<i64>,
) -> Condition {
    let secs = i64::try_from(clock.now_unix_seconds()).unwrap_or(0);
    let ts = k8s_openapi::jiff::Timestamp::from_second(secs)
        .unwrap_or(k8s_openapi::jiff::Timestamp::UNIX_EPOCH);
    Condition {
        last_transition_time: Time(ts),
        message: message.into(),
        observed_generation,
        reason: reason.to_owned(),
        status: if status {
            "True".to_owned()
        } else {
            "False".to_owned()
        },
        type_: condition_type.to_owned(),
    }
}
