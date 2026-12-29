//! `RiffDBScheduledBackup` reconciler (`ADR-0443` Decision 2, `WP-1047`).
//!
//! Parses standard 5-field UTC cron expressions (`min hour dom mon dow`),
//! spawns immutable `RiffDBBackup` CRs with deterministic `BackupNameV1` names,
//! honors `spec.suspend`, and enforces bounded retention while strictly keeping
//! at least `retainCount` newer `Succeeded` backups and reclaiming local copies
//! solely via `RetireOfflineBackup`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use crate::backup_sync::load_s3_credentials_from_secret;
use crate::crd::{
    BackupPhase, RiffDBBackup, RiffDBBackupSpec, RiffDBScheduledBackup, RiffDBScheduledBackupStatus,
};
use crate::ports::{
    Clock, KubeStore, ObjectStoragePort, PortError, RiffDbAdminPort, RiffDbDialTarget,
};
use crate::reconcile::backup::generate_operation_id;
use crate::reconcile::make_condition;

/// Label tying a child `RiffDBBackup` back to its parent `RiffDBScheduledBackup`.
pub const LABEL_SCHEDULED_BACKUP: &str = "riffdb.dev/scheduled-backup";

/// Parsed 5-field UTC cron schedule.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CronSchedule {
    minutes: BTreeSet<u8>,
    hours: BTreeSet<u8>,
    days_of_month: BTreeSet<u8>,
    months: BTreeSet<u8>,
    days_of_week: BTreeSet<u8>,
}

/// Errors emitted while reconciling a `RiffDBScheduledBackup`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScheduledBackupError {
    /// Spec or cron expression is invalid.
    Validation(String),
    /// Underlying Kubernetes, RiffDB admin, or object-storage port error.
    Port(PortError),
}

impl fmt::Display for ScheduledBackupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "scheduled backup validation failed: {msg}"),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for ScheduledBackupError {}

impl From<PortError> for ScheduledBackupError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Summary of actions taken in one scheduled-backup reconcile tick.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScheduledBackupOutcome {
    /// Newly created `RiffDBBackup` name, if a backup was due.
    pub created_backup: Option<String>,
    /// Names of expired backups pruned during this tick.
    pub pruned_backups: Vec<String>,
}

impl CronSchedule {
    /// Parses a standard 5-field UTC cron expression (`minute hour dom month dow`).
    pub fn parse(expr: &str) -> Result<Self, String> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err("cron schedule must have exactly 5 whitespace-separated fields".to_owned());
        }
        Ok(Self {
            minutes: parse_cron_field(fields[0], 0, 59)?,
            hours: parse_cron_field(fields[1], 0, 23)?,
            days_of_month: parse_cron_field(fields[2], 1, 31)?,
            months: parse_cron_field(fields[3], 1, 12)?,
            days_of_week: parse_cron_field(fields[4], 0, 6)?,
        })
    }

    /// Returns true if the UTC minute containing `unix_seconds` matches this schedule.
    #[must_use]
    pub fn matches_unix_seconds(&self, unix_seconds: u64) -> bool {
        let utc = unix_to_utc(unix_seconds);
        self.minutes.contains(&utc.minute)
            && self.hours.contains(&utc.hour)
            && self.days_of_month.contains(&utc.day)
            && self.months.contains(&utc.month)
            && self.days_of_week.contains(&utc.weekday)
    }

    /// Computes the next matching Unix timestamp strictly after `after_unix_seconds`
    /// (bounded scan of up to 366 days).
    #[must_use]
    pub fn next_after(&self, after_unix_seconds: u64) -> Option<u64> {
        let start_min = (after_unix_seconds / 60).saturating_add(1);
        // Bounded search: 366 days * 1440 minutes = 527,040 steps max.
        let max_minutes: u64 = 366 * 1_440;
        for offset in 0..max_minutes {
            let candidate_secs = start_min.saturating_add(offset).saturating_mul(60);
            if self.matches_unix_seconds(candidate_secs) {
                return Some(candidate_secs);
            }
        }
        None
    }
}

fn parse_cron_field(field: &str, min: u8, max: u8) -> Result<BTreeSet<u8>, String> {
    let mut values = BTreeSet::new();
    for part in field.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((lhs, rhs)) => {
                let s: u8 = rhs
                    .parse()
                    .map_err(|_| format!("invalid cron step '{rhs}'"))?;
                if s == 0 {
                    return Err("cron step must be >= 1".to_owned());
                }
                (lhs, s)
            }
            None => (part, 1),
        };
        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let sa: u8 = a
                .parse()
                .map_err(|_| format!("invalid cron range start '{a}'"))?;
            let eb: u8 = b
                .parse()
                .map_err(|_| format!("invalid cron range end '{b}'"))?;
            if sa < min || eb > max || sa > eb {
                return Err(format!("cron range {sa}-{eb} out of bounds {min}..={max}"));
            }
            (sa, eb)
        } else {
            let v: u8 = range_part
                .parse()
                .map_err(|_| format!("invalid cron value '{range_part}'"))?;
            // Accept Sunday as 7 and normalize to 0 for day-of-week.
            let normalized = if max == 6 && v == 7 { 0 } else { v };
            if normalized < min || normalized > max {
                return Err(format!("cron value {v} out of bounds {min}..={max}"));
            }
            (normalized, normalized)
        };
        let mut cur = start;
        while cur <= end {
            values.insert(cur);
            match cur.checked_add(step) {
                Some(next) => cur = next,
                None => break,
            }
        }
    }
    if values.is_empty() {
        return Err(format!("cron field '{field}' matched no values"));
    }
    Ok(values)
}

#[derive(Clone, Copy, Debug)]
struct UtcDateTime {
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    weekday: u8, // 0 = Sunday .. 6 = Saturday
}

fn unix_to_utc(unix_seconds: u64) -> UtcDateTime {
    let total_days = (unix_seconds / 86_400) as i64;
    let secs_of_day = unix_seconds % 86_400;
    let hour = (secs_of_day / 3_600) as u8;
    let minute = ((secs_of_day % 3_600) / 60) as u8;
    // 1970-01-01 was Thursday (4).
    let weekday = ((total_days + 4).rem_euclid(7)) as u8;

    // Howard Hinnant civil-from-days algorithm.
    let z = total_days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(m <= 2)) as i32;

    UtcDateTime {
        year,
        month: m as u8,
        day: d as u8,
        hour,
        minute,
        weekday,
    }
}

fn format_utc_rfc3339(unix_seconds: u64) -> String {
    let secs = i64::try_from(unix_seconds).unwrap_or(0);
    k8s_openapi::jiff::Timestamp::from_second(secs)
        .unwrap_or(k8s_openapi::jiff::Timestamp::UNIX_EPOCH)
        .to_string()
}

/// Builds a deterministic, checked `BackupNameV1` (`<= 64` chars) for a scheduled trigger.
#[must_use]
pub fn deterministic_scheduled_backup_name(schedule_name: &str, unix_seconds: u64) -> String {
    let utc = unix_to_utc(unix_seconds);
    let suffix = format!(
        "-{:04}{:02}{:02}-{:02}{:02}",
        utc.year, utc.month, utc.day, utc.hour, utc.minute
    );
    let max_prefix = 64usize.saturating_sub(suffix.len());
    let clean_prefix: String = schedule_name
        .chars()
        .filter(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_'))
        .take(max_prefix)
        .collect();
    let base = if clean_prefix.is_empty() {
        "sched".to_owned()
    } else {
        clean_prefix
    };
    format!("{base}{suffix}")
}

/// Reconciles one `RiffDBScheduledBackup` against the current list of child `RiffDBBackup` CRs.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_scheduled_backup(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    object_store: &dyn ObjectStoragePort,
    clock: &dyn Clock,
    scheduled: &RiffDBScheduledBackup,
    existing_backups: &[RiffDBBackup],
    dial_target: Option<&RiffDbDialTarget>,
) -> Result<(RiffDBScheduledBackupStatus, ScheduledBackupOutcome), ScheduledBackupError> {
    let namespace = scheduled.metadata.namespace.as_deref().unwrap_or("default");
    let sched_name = scheduled.metadata.name.as_deref().ok_or_else(|| {
        ScheduledBackupError::Validation("RiffDBScheduledBackup missing metadata.name".to_owned())
    })?;
    let observed_gen = scheduled.metadata.generation;

    scheduled
        .spec
        .validate()
        .map_err(|err| ScheduledBackupError::Validation(err.to_string()))?;
    let cron =
        CronSchedule::parse(&scheduled.spec.schedule).map_err(ScheduledBackupError::Validation)?;

    let now = clock.now_unix_seconds();
    let now_minute_rfc = format_utc_rfc3339((now / 60) * 60);
    let next_rfc = cron.next_after(now).map(format_utc_rfc3339);

    let mut status = scheduled.status.clone().unwrap_or_default();
    status.next_schedule_time = next_rfc;

    let mut outcome = ScheduledBackupOutcome::default();

    if scheduled.spec.suspend {
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            true,
            "Suspended",
            "scheduled backup is suspended; no new backups will be created",
            observed_gen,
        )];
        store
            .patch_scheduled_backup_status(namespace, sched_name, status.clone())
            .await?;
        return Ok((status, outcome));
    }

    // 1. Trigger a new RiffDBBackup if the current UTC minute matches and hasn't fired yet.
    let expected_name = deterministic_scheduled_backup_name(sched_name, now);
    let already_exists = existing_backups
        .iter()
        .any(|b| b.metadata.name.as_deref() == Some(expected_name.as_str()));
    let already_triggered_minute =
        status.last_schedule_time.as_deref() == Some(now_minute_rfc.as_str());

    if cron.matches_unix_seconds(now) && !already_exists && !already_triggered_minute {
        let mut labels = BTreeMap::new();
        labels.insert(LABEL_SCHEDULED_BACKUP.to_owned(), sched_name.to_owned());
        labels.insert(
            "app.kubernetes.io/managed-by".to_owned(),
            "riffdb-operator".to_owned(),
        );
        let child = RiffDBBackup {
            metadata: ObjectMeta {
                name: Some(expected_name.clone()),
                namespace: Some(namespace.to_owned()),
                labels: Some(labels),
                ..ObjectMeta::default()
            },
            spec: RiffDBBackupSpec {
                database_ref: scheduled.spec.database_ref.clone(),
                backup_name: expected_name.clone(),
                object_store: scheduled.spec.object_store.clone(),
                local_retention: scheduled.spec.local_retention.clone(),
            },
            status: None,
        };
        store.create_backup(namespace, child).await?;
        status.last_backup_name = Some(expected_name.clone());
        status.last_schedule_time = Some(now_minute_rfc);
        outcome.created_backup = Some(expected_name);
    }

    // 2. Bounded retention pruning: strictly retain at least `retain_count` newest Succeeded backups.
    let mut succeeded: Vec<&RiffDBBackup> = existing_backups
        .iter()
        .filter(|b| {
            b.status
                .as_ref()
                .is_some_and(|st| st.phase == BackupPhase::Succeeded)
        })
        .collect();
    // Sort newest-first using deterministic backup_name lexicographical order (YYYYMMDD-HHMM).
    succeeded.sort_by(|a, b| b.spec.backup_name.cmp(&a.spec.backup_name));

    let keep_min = usize::from(scheduled.spec.retention.retain_count).max(1);
    if succeeded.len() > keep_min {
        let candidates = &succeeded[keep_min..];
        let s3_creds = if scheduled.spec.object_store.enabled {
            let secret = store
                .get_secret(
                    namespace,
                    &scheduled.spec.object_store.credentials_secret_ref,
                )
                .await?
                .ok_or_else(|| {
                    PortError::Permanent(format!(
                        "S3 credentials Secret '{}' not found",
                        scheduled.spec.object_store.credentials_secret_ref
                    ))
                })?;
            Some(load_s3_credentials_from_secret(&secret)?)
        } else {
            None
        };

        for old in candidates {
            let Some(cr_name) = old.metadata.name.as_deref() else {
                continue;
            };
            if let Some(creds) = &s3_creds {
                object_store
                    .delete_backup(&scheduled.spec.object_store, creds, &old.spec.backup_name)
                    .await?;
            }
            if !old.spec.local_retention.retire_after_upload
                && let Some(target) = dial_target
            {
                let (op_bytes, _) = generate_operation_id(clock)?;
                let _ = admin
                    .retire_offline_backup(target, &op_bytes, &old.spec.backup_name)
                    .await?;
            }
            store.delete_backup(namespace, cr_name).await?;
            outcome.pruned_backups.push(cr_name.to_owned());
        }
    }

    status.conditions = vec![make_condition(
        clock,
        "Ready",
        true,
        "ScheduleActive",
        format!("schedule '{}' active", scheduled.spec.schedule),
        observed_gen,
    )];
    store
        .patch_scheduled_backup_status(namespace, sched_name, status.clone())
        .await?;

    Ok((status, outcome))
}
