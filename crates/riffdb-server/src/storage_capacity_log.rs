//! The `RDB-LOG-0311` daemon event (`ADR-0420` decision 8): writes refused
//! for storage capacity, at most once a minute per reason and database. It
//! names the database alias and the closed reason, nothing else.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use riffdb_service::{StorageCapacityRefusal, StorageCapacityRefusalReporter};
use riffdb_types::DatabaseAlias;

/// The least interval between two `RDB-LOG-0311` records of one reason for
/// one database.
pub(crate) const REPEAT_INTERVAL: Duration = Duration::from_secs(60);

/// One database's storage capacity refusal log.
pub(crate) struct StorageCapacityLog {
    database: DatabaseAlias,
    /// The last record written per reason, in [`reason_slot`] order.
    last: Mutex<[Option<Instant>; 2]>,
}

const fn reason_slot(reason: StorageCapacityRefusal) -> usize {
    match reason {
        StorageCapacityRefusal::OverlayCeiling => 0,
        StorageCapacityRefusal::StorageExhausted => 1,
    }
}

impl StorageCapacityLog {
    pub(crate) const fn new(database: DatabaseAlias) -> Self {
        Self {
            database,
            last: Mutex::new([None; 2]),
        }
    }

    /// Whether a refusal for `reason` at `now` writes a record.
    fn admit(&self, reason: StorageCapacityRefusal, now: Instant) -> bool {
        let mut last = match self.last.lock() {
            Ok(last) => last,
            Err(poisoned) => poisoned.into_inner(),
        };
        let slot = &mut last[reason_slot(reason)];
        if slot.is_some_and(|written| now.saturating_duration_since(written) < REPEAT_INTERVAL) {
            return false;
        }
        *slot = Some(now);
        true
    }
}

impl StorageCapacityRefusalReporter for StorageCapacityLog {
    fn refused(&self, reason: StorageCapacityRefusal) {
        if self.admit(reason, Instant::now()) {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::StorageCapacityRefused {
                    database: &self.database,
                    reason,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: TXN-042
    #[test]
    fn each_reason_is_logged_at_most_once_a_minute_per_database() {
        let log = StorageCapacityLog::new(DatabaseAlias::default_alias());
        let start = Instant::now();
        assert!(log.admit(StorageCapacityRefusal::OverlayCeiling, start));
        assert!(!log.admit(StorageCapacityRefusal::OverlayCeiling, start));
        // The other reason has its own limit.
        assert!(log.admit(StorageCapacityRefusal::StorageExhausted, start));
        let almost = start + REPEAT_INTERVAL - Duration::from_millis(1);
        assert!(!log.admit(StorageCapacityRefusal::OverlayCeiling, almost));
        assert!(log.admit(
            StorageCapacityRefusal::OverlayCeiling,
            start + REPEAT_INTERVAL
        ));
        // Another database keeps its own limits.
        let other = StorageCapacityLog::new(DatabaseAlias::default_alias());
        assert!(other.admit(StorageCapacityRefusal::OverlayCeiling, start));
    }
}
