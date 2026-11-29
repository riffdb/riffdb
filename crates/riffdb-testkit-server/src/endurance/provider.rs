//! Provider records (ADR-0386 decision 4).
//!
//! Creation, deletion, shape, and provisioning model come from the
//! provider's own operation records, exported after teardown. The raw export
//! stays operator-local: it names instances, zones, and projects. What is
//! committed is a slot-keyed summary that binds the export by digest and
//! names machines by their topology identifier (`m1`) and specification
//! only.

use super::budget::{Lifetime, MINUTE_MS, used_machine_ms};
use super::topology::{MachineRole, Shape, Topology};
use super::{Finding, FindingCode, PROVIDER_SCHEMA, is_identifier, is_sha256_hex, sha256_hex};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Where the records come from.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// Google Compute Engine operation records.
    Gce,
    /// The local container runtime (a shake-down).
    Local,
}

/// A machine's provisioning model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Provisioning {
    /// Standard capacity.
    Standard,
    /// Preemptible or spot capacity; never serves a qualifying attempt.
    Preemptible,
    /// A local container.
    Local,
}

/// One machine's provider-recorded life.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderMachine {
    /// The topology's machine identifier.
    pub machine: String,
    /// Its role.
    pub role: MachineRole,
    /// The shape the provider recorded.
    pub shape: Shape,
    /// The provisioning model the provider recorded.
    pub provisioning: Provisioning,
    /// Creation, Unix milliseconds.
    pub created_ms: u64,
    /// Deletion, Unix milliseconds; absent when no deletion was recorded.
    pub deleted_ms: Option<u64>,
}

/// The committed, slot-keyed summary.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSummary {
    /// [`PROVIDER_SCHEMA`].
    pub schema: String,
    /// Where the records come from.
    pub provider: ProviderKind,
    /// SHA-256 of the raw operator-local export.
    pub export_sha256: String,
    /// Every machine the attempt created.
    pub machines: Vec<ProviderMachine>,
}

impl ProviderSummary {
    /// Each machine's lifetime.
    #[must_use]
    pub fn lifetimes(&self) -> Vec<Lifetime> {
        self.machines
            .iter()
            .map(|m| Lifetime {
                created_ms: m.created_ms,
                deleted_ms: m.deleted_ms,
            })
            .collect()
    }

    /// Machine-minutes the provider recorded, rounded up; a machine without
    /// a deletion record counts to `now_ms`.
    #[must_use]
    pub fn machine_minutes(&self, now_ms: u64) -> u64 {
        used_machine_ms(&self.lifetimes(), now_ms).div_ceil(MINUTE_MS)
    }

    /// The earliest creation.
    #[must_use]
    pub fn first_created_ms(&self) -> Option<u64> {
        self.machines.iter().map(|m| m.created_ms).min()
    }

    /// Structural findings.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        if self.schema != PROVIDER_SCHEMA
            || !is_sha256_hex(&self.export_sha256)
            || self.machines.is_empty()
            || self.machines.len() > super::topology::MAX_MACHINES * 4
        {
            out.push(Finding::new(
                FindingCode::Malformed,
                "the provider summary is malformed",
            ));
        }
        for machine in &self.machines {
            if !is_identifier(&machine.machine)
                || machine.deleted_ms.is_some_and(|d| d < machine.created_ms)
            {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    format!("provider record of {:.64} is malformed", machine.machine),
                ));
            }
        }
        if let Ok(value) = serde_json::to_value(self) {
            out.extend(super::disclosure::scan(&value));
        }
        out
    }
}

/// Binds an operator-local Compute Engine export to the operator-local cloud
/// topology: `{"operations": [...], "instances": [...]}`, where operations
/// are `gcloud compute operations list --format=json` records and instances
/// are `gcloud compute instances describe --format=json` records taken
/// before deletion. Only machines the topology names are summarised.
///
/// # Errors
///
/// Returns findings if the export is malformed, a topology machine has no
/// creation record or shape, a machine type is unknown, an insert or delete
/// did not complete or carries an error, creation and deletion records do
/// not pair, or the export holds a run-named instance (`test<N>`) the
/// topology does not name. A recreated machine is one record per lifetime.
pub fn bind_gce_export(raw: &[u8], topology: &Topology) -> Result<ProviderSummary, Vec<Finding>> {
    let malformed = |detail: &str| vec![Finding::new(FindingCode::Malformed, detail)];
    if raw.len() as u64 > super::MAX_DOCUMENT_BYTES {
        return Err(malformed("the provider export exceeds its bound"));
    }
    let value: Value =
        serde_json::from_slice(raw).map_err(|_| malformed("the provider export does not parse"))?;
    let operations = value
        .get("operations")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("the provider export has no operations"))?;
    let instances = value
        .get("instances")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("the provider export has no instances"))?;
    let by_resource: BTreeMap<&str, &super::topology::Machine> = topology
        .machines
        .iter()
        .filter_map(|m| m.cloud.as_ref().map(|c| (c.resource.as_str(), m)))
        .collect();
    let mut findings = Vec::new();
    // Every insert and delete of a run machine, in time order, paired into
    // lifetimes: a recreated machine is a second lifetime.
    let mut events: BTreeMap<&str, Vec<(u64, bool)>> = BTreeMap::new();
    for operation in operations {
        let kind = operation.get("operationType").and_then(Value::as_str);
        let Some(target) = operation
            .get("targetLink")
            .and_then(Value::as_str)
            .and_then(|link| link.rsplit_once("/instances/").map(|(_, name)| name))
        else {
            continue;
        };
        let (Some(kind @ ("insert" | "delete")), Some(machine)) = (kind, by_resource.get(target))
        else {
            if matches!(kind, Some("insert" | "delete")) && is_run_resource(target) {
                findings.push(Finding::new(
                    FindingCode::Malformed,
                    "the provider export holds an instance of the run the topology does not name",
                ));
            }
            continue;
        };
        let status = operation.get("status").and_then(Value::as_str);
        if status != Some("DONE") || operation.get("error").is_some_and(|e| !e.is_null()) {
            findings.push(Finding::new(
                FindingCode::Malformed,
                format!(
                    "a provider {kind} of machine {:.64} did not complete without error",
                    machine.machine
                ),
            ));
            continue;
        }
        let time = operation
            .get("endTime")
            .and_then(Value::as_str)
            .and_then(parse_rfc3339_ms)
            .ok_or_else(|| malformed("a provider operation has no parseable end time"))?;
        events
            .entry(machine.machine.as_str())
            .or_default()
            .push((time, kind == "insert"));
    }
    let mut shapes: BTreeMap<&str, (Shape, Provisioning)> = BTreeMap::new();
    for instance in instances {
        let Some(name) = instance.get("name").and_then(Value::as_str) else {
            continue;
        };
        let Some(machine) = by_resource.get(name) else {
            if is_run_resource(name) {
                findings.push(Finding::new(
                    FindingCode::Malformed,
                    "the provider export describes an instance of the run the topology does not name",
                ));
            }
            continue;
        };
        let shape = instance
            .get("machineType")
            .and_then(Value::as_str)
            .and_then(|link| link.rsplit('/').next())
            .and_then(gce_shape)
            .ok_or_else(|| malformed("a provider instance has an unknown machine type"))?;
        let scheduling = instance.get("scheduling");
        let preemptible = scheduling
            .and_then(|s| s.get("preemptible"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || scheduling
                .and_then(|s| s.get("provisioningModel"))
                .and_then(Value::as_str)
                .is_some_and(|m| m != "STANDARD");
        let provisioning = if preemptible {
            Provisioning::Preemptible
        } else {
            Provisioning::Standard
        };
        shapes.insert(machine.machine.as_str(), (shape, provisioning));
    }
    let mut machines = Vec::new();
    for machine in &topology.machines {
        let id = machine.machine.as_str();
        let (Some(list), Some((shape, provisioning))) = (events.get_mut(id), shapes.get(id)) else {
            findings.push(Finding::new(
                FindingCode::Malformed,
                format!("machine {id:.64} has no creation record or shape in the provider export"),
            ));
            continue;
        };
        list.sort_unstable();
        let mut open: Option<u64> = None;
        for &(time, insert) in list.iter() {
            match (insert, open) {
                (true, None) => open = Some(time),
                (false, Some(created_ms)) => {
                    machines.push(ProviderMachine {
                        machine: id.into(),
                        role: machine.role,
                        shape: shape.clone(),
                        provisioning: *provisioning,
                        created_ms,
                        deleted_ms: Some(time),
                    });
                    open = None;
                }
                (true, Some(_)) | (false, None) => findings.push(Finding::new(
                    FindingCode::Malformed,
                    format!("machine {id:.64} has unpaired provider creation and deletion records"),
                )),
            }
        }
        if let Some(created_ms) = open {
            machines.push(ProviderMachine {
                machine: id.into(),
                role: machine.role,
                shape: shape.clone(),
                provisioning: *provisioning,
                created_ms,
                deleted_ms: None,
            });
        }
        if !machines.iter().any(|m| m.machine == id) {
            findings.push(Finding::new(
                FindingCode::Malformed,
                format!("machine {id:.64} has no creation record in the provider export"),
            ));
        }
    }
    if !findings.is_empty() {
        findings.truncate(64);
        return Err(findings);
    }
    Ok(ProviderSummary {
        schema: PROVIDER_SCHEMA.into(),
        provider: ProviderKind::Gce,
        export_sha256: sha256_hex(raw),
        machines,
    })
}

/// Whether `name` is shaped like a run resource (`test<N>`, ADR-0386
/// decision 6's generic names).
#[must_use]
pub fn is_run_resource(name: &str) -> bool {
    name.strip_prefix("test")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// A Compute Engine machine type's shape: `<series>-standard-<n>`,
/// `-highmem-`, `-highcpu-`, or `<series>-custom-<n>-<mib>`.
#[must_use]
pub fn gce_shape(machine_type: &str) -> Option<Shape> {
    let parts = machine_type.split('-').collect::<Vec<_>>();
    match parts.as_slice() {
        [_, class, n] => {
            let vcpu: u32 = n.parse().ok()?;
            let memory_gib = match *class {
                "standard" => vcpu.checked_mul(4)?,
                "highmem" => vcpu.checked_mul(8)?,
                "highcpu" => vcpu,
                _ => return None,
            };
            Some(Shape { vcpu, memory_gib })
        }
        [_, "custom", n, mib] => {
            let vcpu: u32 = n.parse().ok()?;
            let mib: u32 = mib.parse().ok()?;
            mib.is_multiple_of(1024).then_some(Shape {
                vcpu,
                memory_gib: mib / 1024,
            })
        }
        _ => None,
    }
}

/// Parses an RFC 3339 timestamp (`2026-11-28T10:00:00.123-08:00`) to Unix
/// milliseconds.
#[must_use]
pub fn parse_rfc3339_ms(text: &str) -> Option<u64> {
    let bytes = text.as_bytes();
    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || !matches!(bytes[10], b'T' | b't')
    {
        return None;
    }
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let slice = text.get(range)?;
        slice
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| slice.parse().ok())?
    };
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    if bytes[13] != b':' || bytes[16] != b':' {
        return None;
    }
    let (hour, minute, second) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut index = 19;
    let mut millis = 0_i64;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        let fraction = text.get(start..index)?;
        if fraction.is_empty() {
            return None;
        }
        let padded = format!("{:0<3}", &fraction[..fraction.len().min(3)]);
        millis = padded.parse().ok()?;
    }
    let offset_minutes = match bytes.get(index)? {
        b'Z' | b'z' if index + 1 == bytes.len() => 0,
        sign @ (b'+' | b'-') if index + 6 == bytes.len() && bytes[index + 3] == b':' => {
            let hours = num(index + 1..index + 3)?;
            let minutes = num(index + 4..index + 6)?;
            let total = hours * 60 + minutes;
            if *sign == b'+' { total } else { -total }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offset_minutes * 60;
    u64::try_from(seconds * 1000 + millis).ok()
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_index = (month + 9) % 12;
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}
