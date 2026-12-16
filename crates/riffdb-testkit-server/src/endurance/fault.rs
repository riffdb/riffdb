//! Fault mechanisms (ADR-0386 decision 5), all orchestrator-only.
//!
//! Each scheduled action maps to one mechanism per placement. Link faults
//! (sever, delay, heal, non-transitive partition) are the per-link relay on
//! the load machine for both placements. On separate machines a storage
//! stall suspends the slot's device-mapper data device and resumes it, a
//! clock step disables time synchronisation and steps the wall clock, and
//! signals go to the slot's service. On a workstation a stall is a process
//! stop, and a clock step is skipped and listed (it would step the shared
//! host clock).
//!
//! Remote commands are never run from here. [`cloud_plan`] renders them as
//! argument vectors for review. It is plan-only: no executor for the plan
//! exists. The plan names machines by the operator-local topology's generic
//! resource names (`test1`) and embeds no address, hostname, or credential.

use super::action::SkipReason;
use super::schedule::{Action, OperatorOp, Schedule};
use super::topology::{Topology, TopologyKind};
use std::io;

/// What a workstation does for one action.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalMechanism {
    /// Sever the links.
    Sever(Vec<String>),
    /// Heal one link.
    Heal(String),
    /// Heal every link.
    HealAll,
    /// Delay one link.
    Delay(String, u64),
    /// Send a signal to the slot's container: `KILL`, `STOP`, or `CONT`.
    Signal(String, &'static str),
    /// Stop the slot's daemon for the stall, then resume it.
    StallAsStop(String, u32),
    /// Start the slot's daemon again and wait for readiness.
    Restart(String),
    /// Execute a closed operator or public-surface scenario probe.
    Operator {
        /// The target slot.
        slot: String,
        /// The target database.
        database: String,
        /// The operation.
        op: OperatorOp,
    },
    /// Pause writers, drain consumers, and verify replica convergence.
    QuiescentCheckpoint {
        /// The target database.
        database: String,
    },
    /// Not supported on this placement; listed in the receipt.
    Skip(SkipReason),
}

/// The workstation mechanism of `action`.
#[must_use]
pub fn local_mechanism(action: &Action) -> LocalMechanism {
    match action {
        Action::Sever { link } => LocalMechanism::Sever(vec![link.clone()]),
        Action::Partition { links } => LocalMechanism::Sever(links.clone()),
        Action::Heal { link } => LocalMechanism::Heal(link.clone()),
        Action::HealAll {} => LocalMechanism::HealAll,
        Action::Delay { link, millis } => LocalMechanism::Delay(link.clone(), u64::from(*millis)),
        Action::Kill { slot } => LocalMechanism::Signal(slot.clone(), "KILL"),
        Action::Stop { slot } => LocalMechanism::Signal(slot.clone(), "STOP"),
        Action::Resume { slot } => LocalMechanism::Signal(slot.clone(), "CONT"),
        Action::StorageStall { slot, seconds } => {
            LocalMechanism::StallAsStop(slot.clone(), *seconds)
        }
        Action::Restart { slot } => LocalMechanism::Restart(slot.clone()),
        Action::Operator { slot, database, op } => LocalMechanism::Operator {
            slot: slot.clone(),
            database: database.clone(),
            op: *op,
        },
        Action::QuiescentCheckpoint { database } => LocalMechanism::QuiescentCheckpoint {
            database: database.clone(),
        },
        Action::ClockStep { .. } => LocalMechanism::Skip(SkipReason::UnsupportedPlacement),
    }
}

/// One planned remote step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlannedStep {
    /// The scheduled action, or `provision` / `teardown`.
    pub action: String,
    /// The argument vector, never run through a shell.
    pub argv: Vec<String>,
}

fn is_generic_resource(name: &str) -> bool {
    name.strip_prefix("test")
        .is_some_and(|n| !n.is_empty() && n.len() <= 3 && n.bytes().all(|b| b.is_ascii_digit()))
}

fn ssh(resource: &str, command: &[&str]) -> Vec<String> {
    let mut argv = vec!["ssh".to_owned(), resource.to_owned(), "sudo".to_owned()];
    argv.extend(command.iter().map(|s| (*s).to_owned()));
    argv
}

/// The plan, never executed here, of a cloud attempt: provisioning, every scheduled
/// action's remote steps, and teardown. Link faults need no remote step.
///
/// # Errors
///
/// Fails if the topology is not a complete cloud description, a resource
/// name is not generic (`test1`), or an action names an unknown slot.
pub fn cloud_plan(topology: &Topology, schedule: &Schedule) -> io::Result<Vec<PlannedStep>> {
    if topology.kind != TopologyKind::Cloud || !topology.structural_findings(true).is_empty() {
        return Err(super::invalid(
            "the cloud plan needs a complete cloud topology",
        ));
    }
    let mut placements = std::collections::BTreeMap::new();
    for machine in &topology.machines {
        let cloud = machine
            .cloud
            .as_ref()
            .ok_or_else(|| super::invalid("a cloud machine has no placement"))?;
        if !is_generic_resource(&cloud.resource) {
            return Err(super::invalid(
                "cloud resource names must be generic (test1, test2, ...)",
            ));
        }
        placements.insert(machine.machine.as_str(), (machine, cloud));
    }
    let mut steps = Vec::new();
    for (machine, cloud) in placements.values() {
        steps.push(PlannedStep {
            action: "provision".into(),
            argv: vec![
                "gcloud".into(),
                "compute".into(),
                "instances".into(),
                "create".into(),
                cloud.resource.clone(),
                format!("--zone={}", cloud.zone),
                format!("--machine-type=n2-standard-{}", machine.shape.vcpu),
                "--provisioning-model=STANDARD".into(),
                format!(
                    "--create-disk=name={},size={}GB,type=pd-ssd,auto-delete=yes",
                    cloud.disk_resource, machine.data_disk.size_gib
                ),
            ],
        });
    }
    let slot_machine = |slot: &str| {
        topology
            .slot(slot)
            .and_then(|s| placements.get(s.machine.as_str()))
            .ok_or_else(|| super::invalid("an action names an unknown slot"))
    };
    for scheduled in &schedule.actions {
        let service = |slot: &str| format!("riffdbd-{slot}.service");
        let argvs: Vec<Vec<String>> = match &scheduled.action {
            Action::Sever { .. }
            | Action::Heal { .. }
            | Action::Delay { .. }
            | Action::Partition { .. }
            | Action::HealAll {}
            | Action::Operator { .. }
            | Action::QuiescentCheckpoint { .. } => Vec::new(),
            Action::StorageStall { slot, seconds } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![
                    ssh(&cloud.resource, &["dmsetup", "suspend", &cloud.data_device]),
                    ssh(
                        &cloud.resource,
                        &[
                            "sh",
                            "-c",
                            &format!("sleep {seconds}; dmsetup resume {}", cloud.data_device),
                        ],
                    ),
                ]
            }
            Action::ClockStep { slot, seconds } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![
                    ssh(&cloud.resource, &["timedatectl", "set-ntp", "false"]),
                    ssh(
                        &cloud.resource,
                        &["date", "-s", &format!("{seconds:+} seconds")],
                    ),
                    // Time sync comes back on, so the step is a fault with
                    // an end rather than a lasting skew.
                    ssh(&cloud.resource, &["timedatectl", "set-ntp", "true"]),
                ]
            }
            Action::Kill { slot } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![ssh(
                    &cloud.resource,
                    &["systemctl", "kill", "--signal=KILL", &service(slot)],
                )]
            }
            Action::Stop { slot } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![ssh(
                    &cloud.resource,
                    &["systemctl", "kill", "--signal=STOP", &service(slot)],
                )]
            }
            Action::Resume { slot } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![ssh(
                    &cloud.resource,
                    &["systemctl", "kill", "--signal=CONT", &service(slot)],
                )]
            }
            Action::Restart { slot } => {
                let (_, cloud) = slot_machine(slot)?;
                vec![ssh(
                    &cloud.resource,
                    &["systemctl", "restart", &service(slot)],
                )]
            }
        };
        for argv in argvs {
            steps.push(PlannedStep {
                action: scheduled.id.clone(),
                argv,
            });
        }
    }
    for (_, cloud) in placements.values() {
        steps.push(PlannedStep {
            action: "teardown".into(),
            argv: vec![
                "gcloud".into(),
                "compute".into(),
                "instances".into(),
                "delete".into(),
                cloud.resource.clone(),
                format!("--zone={}", cloud.zone),
                "--quiet".into(),
            ],
        });
    }
    Ok(steps)
}
