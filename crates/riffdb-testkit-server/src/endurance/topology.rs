//! The topology description: slots, placement, disks, and links, as data
//! (ADR-0386 decisions 1, 6, and 8).
//!
//! One orchestration reads one description. The committed local description
//! (`fixtures/endurance/multi-node-topology-local-v1.json`) runs every node
//! as a container with every link through the relay; the operator-local
//! cloud description (`multi-node-topology-cloud-v<N>.json`) adds, per
//! machine, the resource name, zone, address, and data device the
//! orchestrator needs to reach it. That description is never committed:
//! [`check_committed`] rejects a committed topology of the cloud kind, or one
//! carrying a zone, address, or resource name, whatever its file name, and
//! the full battery runs it over every tracked file.

use super::disclosure;
use super::{
    Finding, FindingCode, MAX_ID, TOPOLOGY_SCHEMA, canonical_bytes, is_identifier, sha256_hex,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The most machines a topology may declare.
pub const MAX_MACHINES: usize = 16;
/// The most slots a topology may declare.
pub const MAX_SLOTS: usize = 32;
/// The most links a topology may declare.
pub const MAX_LINKS: usize = 256;

/// Where the topology runs.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyKind {
    /// Containers on one workstation; the only committed kind.
    Local,
    /// Separate cloud machines; operator-local only.
    Cloud,
}

/// A machine's role.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MachineRole {
    /// Holds one replica slot per profile.
    Replica,
    /// Holds the workers, relays, recorder, controller, and the rotating slot.
    Load,
}

/// A campaign profile.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileId {
    /// Profile A: quorum under a control plane, 24 measured hours.
    A,
    /// Profile B: a hardened local-acknowledgement pair, 3 measured hours.
    B,
}

/// A machine's specification; never its identity.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    /// Virtual CPUs.
    pub vcpu: u32,
    /// Memory in GiB.
    pub memory_gib: u32,
}

/// A machine's separate data disk.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Disk {
    /// The disk's slot-like identifier (`d1`), never a resource name.
    pub disk: String,
    /// Size in GiB.
    pub size_gib: u32,
    /// Storage class.
    pub class: DiskClass,
    /// Whether the disk is mapped through device-mapper, so the storage
    /// stall can suspend it.
    pub device_mapper: bool,
}

/// A data disk's storage class.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskClass {
    /// A durable network or local SSD.
    DurableSsd,
    /// A directory on the workstation's shared device.
    WorkstationDirectory,
}

/// What an operator-local cloud description adds per machine. Never
/// committed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CloudPlacement {
    /// The instance's resource name (`test1`).
    pub resource: String,
    /// The data disk's resource name.
    pub disk_resource: String,
    /// The zone.
    pub zone: String,
    /// The private address the orchestrator reaches the machine at.
    pub address: String,
    /// The device-mapper name of the data disk on the machine.
    pub data_device: String,
}

/// One machine.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    /// The machine's identifier in evidence (`m1`).
    pub machine: String,
    /// Its role.
    pub role: MachineRole,
    /// Its specification.
    pub shape: Shape,
    /// Its separate data disk.
    pub data_disk: Disk,
    /// Operator-local placement; only in a cloud description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud: Option<CloudPlacement>,
}

/// One replica slot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    /// The slot name (`a1`).
    pub slot: String,
    /// Its profile.
    pub profile: ProfileId,
    /// The machine whose data disk holds it.
    pub machine: String,
}

/// Why a link exists.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkPurpose {
    /// Replication, control plane, and peer traffic between two slots.
    Peer,
    /// Client traffic from the load machine to a slot.
    Client,
}

/// One directed link: `from` dials `to`, through its own relay.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    /// The link's identifier (`a2-a1`).
    pub link: String,
    /// The dialling slot, or `load`.
    pub from: String,
    /// The dialled slot.
    pub to: String,
    /// Why it exists.
    pub purpose: LinkPurpose,
}

/// A topology description.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Topology {
    /// [`TOPOLOGY_SCHEMA`].
    pub schema: String,
    /// Where it runs.
    pub kind: TopologyKind,
    /// Every machine.
    pub machines: Vec<Machine>,
    /// Every replica slot.
    pub slots: Vec<Slot>,
    /// Every link.
    pub links: Vec<Link>,
}

/// The name of the load machine as a link endpoint.
pub const LOAD: &str = "load";

impl Topology {
    /// The description without operator-local placement: what evidence may
    /// carry and what the manifest binds.
    #[must_use]
    pub fn shape(&self) -> Self {
        let mut shape = self.clone();
        for machine in &mut shape.machines {
            machine.cloud = None;
        }
        shape
    }

    /// The digest of [`Topology::shape`]'s canonical bytes.
    ///
    /// # Panics
    ///
    /// Never: a topology always serializes.
    #[must_use]
    pub fn shape_sha256(&self) -> String {
        sha256_hex(&canonical_bytes(&self.shape()).expect("a topology serializes"))
    }

    /// The machine named `machine`.
    #[must_use]
    pub fn machine(&self, machine: &str) -> Option<&Machine> {
        self.machines.iter().find(|m| m.machine == machine)
    }

    /// The slot named `slot`.
    #[must_use]
    pub fn slot(&self, slot: &str) -> Option<&Slot> {
        self.slots.iter().find(|s| s.slot == slot)
    }

    /// The slots of `profile`, in declaration order.
    #[must_use]
    pub fn profile_slots(&self, profile: ProfileId) -> Vec<&Slot> {
        self.slots.iter().filter(|s| s.profile == profile).collect()
    }

    /// The link from `from` to `to`.
    #[must_use]
    pub fn link(&self, from: &str, to: &str) -> Option<&Link> {
        self.links.iter().find(|l| l.from == from && l.to == to)
    }

    /// Structural findings: schema, bounds, unique identifiers, references,
    /// and the kind's placement fields. A cloud description must carry its
    /// placement; its shape (`placement_required == false`) must not.
    #[must_use]
    pub fn structural_findings(&self, placement_required: bool) -> Vec<Finding> {
        let mut out = Vec::new();
        let mut bad = |detail: String| out.push(Finding::new(FindingCode::Malformed, detail));
        if self.schema != TOPOLOGY_SCHEMA {
            bad("topology schema is not the v1 topology schema".into());
        }
        if self.machines.is_empty() || self.machines.len() > MAX_MACHINES {
            bad(format!(
                "topology declares {} machines",
                self.machines.len()
            ));
        }
        if self.slots.is_empty() || self.slots.len() > MAX_SLOTS {
            bad(format!("topology declares {} slots", self.slots.len()));
        }
        if self.links.len() > MAX_LINKS {
            bad(format!("topology declares {} links", self.links.len()));
        }
        let mut machines = BTreeSet::new();
        let mut disks = BTreeSet::new();
        for machine in &self.machines {
            if !is_identifier(&machine.machine) || !machines.insert(machine.machine.as_str()) {
                bad(format!(
                    "machine identifier {:.64} is malformed or repeated",
                    machine.machine
                ));
            }
            if !is_identifier(&machine.data_disk.disk)
                || !disks.insert(machine.data_disk.disk.as_str())
            {
                bad(format!(
                    "machine {:.64} shares or misnames its data disk",
                    machine.machine
                ));
            }
            match (self.kind, &machine.cloud) {
                (TopologyKind::Local, Some(_)) => bad(format!(
                    "local machine {:.64} carries cloud placement",
                    machine.machine
                )),
                (TopologyKind::Cloud, None) if placement_required => bad(format!(
                    "cloud machine {:.64} has no placement",
                    machine.machine
                )),
                (TopologyKind::Cloud, Some(_)) if !placement_required => bad(format!(
                    "the shape of cloud machine {:.64} carries its placement",
                    machine.machine
                )),
                (TopologyKind::Cloud, Some(cloud)) => {
                    for field in [
                        &cloud.resource,
                        &cloud.disk_resource,
                        &cloud.zone,
                        &cloud.address,
                        &cloud.data_device,
                    ] {
                        if field.is_empty() || field.len() > MAX_ID {
                            bad(format!(
                                "cloud machine {:.64} has an empty or oversized placement field",
                                machine.machine
                            ));
                        }
                    }
                }
                (TopologyKind::Local | TopologyKind::Cloud, None) => {}
            }
        }
        let mut slots = BTreeSet::new();
        for slot in &self.slots {
            if !is_identifier(&slot.slot) || slot.slot == LOAD || !slots.insert(slot.slot.as_str())
            {
                bad(format!("slot {:.64} is malformed or repeated", slot.slot));
            }
            if !machines.contains(slot.machine.as_str()) {
                bad(format!(
                    "slot {:.64} names an undeclared machine",
                    slot.slot
                ));
            }
        }
        let mut links = BTreeSet::new();
        let mut pairs = BTreeSet::new();
        for link in &self.links {
            if !is_identifier(&link.link) || !links.insert(link.link.as_str()) {
                bad(format!("link {:.64} is malformed or repeated", link.link));
            }
            if !pairs.insert((link.from.as_str(), link.to.as_str())) {
                bad(format!("link {:.64} repeats a directed pair", link.link));
            }
            let from_ok = match link.purpose {
                LinkPurpose::Client => link.from == LOAD,
                LinkPurpose::Peer => slots.contains(link.from.as_str()),
            };
            if !from_ok || !slots.contains(link.to.as_str()) || link.from == link.to {
                bad(format!(
                    "link {:.64} names undeclared or wrong endpoints",
                    link.link
                ));
            }
            if link.purpose == LinkPurpose::Peer
                && self.slot(&link.from).map(|s| s.profile)
                    != self.slot(&link.to).map(|s| s.profile)
            {
                bad(format!("peer link {:.64} crosses profiles", link.link));
            }
        }
        out
    }

    /// Placement rules every topology meets, local or cloud: within a
    /// profile, no two replicas share a machine or a disk; every pair of a
    /// profile's slots has a peer link each way; the load machine has a
    /// client link to every slot.
    #[must_use]
    pub fn placement_findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        for profile in [ProfileId::A, ProfileId::B] {
            let slots = self.profile_slots(profile);
            let mut used = BTreeSet::new();
            for slot in &slots {
                if !used.insert(slot.machine.as_str()) {
                    out.push(Finding::new(
                        FindingCode::PlacementDiffers,
                        format!(
                            "slot {:.64} shares machine {:.64} with another slot of its profile",
                            slot.slot, slot.machine
                        ),
                    ));
                }
            }
            for from in &slots {
                if self.link(LOAD, &from.slot).is_none() {
                    out.push(Finding::new(
                        FindingCode::PlacementDiffers,
                        format!(
                            "slot {:.64} has no client link through the relay",
                            from.slot
                        ),
                    ));
                }
                for to in &slots {
                    if from.slot != to.slot && self.link(&from.slot, &to.slot).is_none() {
                        out.push(Finding::new(
                            FindingCode::PlacementDiffers,
                            format!(
                                "no peer link from {:.64} to {:.64} through the relay",
                                from.slot, to.slot
                            ),
                        ));
                    }
                }
            }
        }
        out
    }

    /// ADR-0386 decision 1's machines and ADR-0385 decisions 3 and 4's
    /// slots: the only topology a campaign attempt may run on (END-013).
    #[must_use]
    pub fn campaign_findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        let mut differs = |code: FindingCode, detail: String| out.push(Finding::new(code, detail));
        if self.kind != TopologyKind::Cloud {
            differs(
                FindingCode::TopologyDiffers,
                "a campaign attempt runs on separate cloud machines".into(),
            );
        }
        let replicas = self
            .machines
            .iter()
            .filter(|m| m.role == MachineRole::Replica)
            .collect::<Vec<_>>();
        let loads = self
            .machines
            .iter()
            .filter(|m| m.role == MachineRole::Load)
            .collect::<Vec<_>>();
        if replicas.len() != 4 || loads.len() != 1 {
            differs(
                FindingCode::TopologyDiffers,
                format!(
                    "{} replica and {} load machines, not four and one",
                    replicas.len(),
                    loads.len()
                ),
            );
        }
        for machine in &replicas {
            if machine.shape
                != (Shape {
                    vcpu: 4,
                    memory_gib: 16,
                })
                || !campaign_disk(&machine.data_disk)
                || !machine.data_disk.device_mapper
            {
                differs(
                    FindingCode::TopologyDiffers,
                    format!(
                        "replica machine {:.64} is not 4 vCPU, 16 GiB, with a 250 GiB device-mapped SSD",
                        machine.machine
                    ),
                );
            }
        }
        for machine in &loads {
            if machine.shape
                != (Shape {
                    vcpu: 8,
                    memory_gib: 32,
                })
                || !campaign_disk(&machine.data_disk)
            {
                differs(
                    FindingCode::TopologyDiffers,
                    format!(
                        "load machine {:.64} is not 8 vCPU, 32 GiB, with a 250 GiB SSD",
                        machine.machine
                    ),
                );
            }
        }
        let expected: BTreeMap<&str, ProfileId> = [
            ("a1", ProfileId::A),
            ("a2", ProfileId::A),
            ("a3", ProfileId::A),
            ("a4", ProfileId::A),
            ("a5", ProfileId::A),
            ("b1", ProfileId::B),
            ("b2", ProfileId::B),
        ]
        .into_iter()
        .collect();
        let declared: BTreeMap<&str, ProfileId> = self
            .slots
            .iter()
            .map(|s| (s.slot.as_str(), s.profile))
            .collect();
        if declared != expected {
            differs(
                FindingCode::TopologyDiffers,
                "slots are not a1 to a5 in profile A and b1, b2 in profile B".into(),
            );
        }
        let role_of = |slot: &str| {
            self.slot(slot)
                .and_then(|s| self.machine(&s.machine))
                .map(|m| m.role)
        };
        for slot in ["a1", "a2", "a3", "a4", "b1", "b2"] {
            if role_of(slot).is_some_and(|role| role != MachineRole::Replica) {
                differs(
                    FindingCode::PlacementDiffers,
                    format!("slot {slot} is not on a replica machine"),
                );
            }
        }
        if role_of("a5").is_some_and(|role| role != MachineRole::Load) {
            differs(
                FindingCode::PlacementDiffers,
                "the rotating slot a5 is not on the load machine's own disk".into(),
            );
        }
        out.extend(self.placement_findings());
        out
    }
}

fn campaign_disk(disk: &Disk) -> bool {
    disk.size_gib == 250 && disk.class == DiskClass::DurableSsd
}

/// Keys that only an operator-local cloud description carries.
const PLACEMENT_KEYS: &[&str] = &[
    "resource",
    "disk_resource",
    "zone",
    "region",
    "address",
    "data_device",
    "project",
    "hostname",
    "ip",
    "cloud",
];

/// Whether `value` looks like a topology description: it names the topology
/// schema, or has `machines` and `slots` arrays.
#[must_use]
pub fn looks_like_topology(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object
        .get("schema")
        .and_then(Value::as_str)
        .is_some_and(|schema| schema.starts_with("riffdb.multi-node-endurance-topology"))
        || (object.get("machines").is_some_and(Value::is_array)
            && object.get("slots").is_some_and(Value::is_array))
}

/// The largest tracked file the committed check reads; a larger one fails.
pub const MAX_COMMITTED_BYTES: u64 = 64 << 20;

/// Reads a tracked file for the committed check: regular, unlinked, and at
/// most [`MAX_COMMITTED_BYTES`].
///
/// # Errors
///
/// Fails if the file is a symlink, not a regular file, oversized, or
/// unreadable.
pub fn read_committed(path: &std::path::Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        return Err(super::invalid("not a regular unlinked file"));
    }
    if metadata.len() > MAX_COMMITTED_BYTES {
        return Err(super::invalid(
            "the file exceeds the committed check's bound",
        ));
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_COMMITTED_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_COMMITTED_BYTES {
        return Err(super::invalid(
            "the file exceeds the committed check's bound",
        ));
    }
    Ok(bytes)
}

/// The deepest nesting the content search descends.
const MAX_SEARCH_DEPTH: usize = 64;
/// The most topology-shaped values one file may hold before it fails.
const MAX_FOUND: usize = 16;

/// How many times a JSON document held in a string is decoded inside
/// another.
const MAX_DECODE_DEPTH: usize = 4;
/// The most JSON value starts the embedded search tries in one text file.
const MAX_EMBEDDED_STARTS: usize = 1 << 16;

/// Every topology-shaped value in `value`, at any depth up to the bound,
/// decoding a string that holds a JSON object or array as a document of its
/// own (to [`MAX_DECODE_DEPTH`]).
fn topologies(value: &Value, depth: usize, decoded: usize, out: &mut Vec<Value>) -> bool {
    if depth > MAX_SEARCH_DEPTH || out.len() > MAX_FOUND {
        return false;
    }
    if looks_like_topology(value) {
        out.push(value.clone());
    }
    match value {
        Value::Object(map) => map.values().all(|v| topologies(v, depth + 1, decoded, out)),
        Value::Array(items) => items.iter().all(|v| topologies(v, depth + 1, decoded, out)),
        Value::String(text) => {
            let trimmed = text.trim_start();
            if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
                return true;
            }
            match serde_json::from_str::<Value>(text) {
                Ok(inner) if decoded < MAX_DECODE_DEPTH => {
                    topologies(&inner, depth + 1, decoded + 1, out)
                }
                Ok(_) => false,
                Err(_) => true,
            }
        }
        _ => true,
    }
}

/// The JSON values a text file holds: the whole file, else each line that
/// parses (JSON Lines), and, when the text mentions both `machines` and
/// `slots`, every JSON object embedded anywhere in it. `None` when the
/// embedded search exceeds its bound.
fn json_values(text: &str) -> Option<Vec<Value>> {
    if let Ok(value) = serde_json::from_str::<Value>(text) {
        return Some(vec![value]);
    }
    let mut values = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if (trimmed.starts_with('{') || trimmed.starts_with('['))
            && let Ok(value) = serde_json::from_str::<Value>(trimmed)
        {
            values.push(value);
        }
    }
    if text.contains("machines") && text.contains("slots") {
        let mut starts = 0;
        let mut at = 0;
        while let Some(offset) = text[at..].find('{') {
            let start = at + offset;
            starts += 1;
            if starts > MAX_EMBEDDED_STARTS {
                return None;
            }
            let mut stream =
                serde_json::Deserializer::from_str(&text[start..]).into_iter::<Value>();
            match stream.next() {
                Some(Ok(value)) => {
                    at = start + stream.byte_offset().max(1);
                    values.push(value);
                }
                _ => at = start + 1,
            }
        }
    }
    Some(values)
}

/// A YAML-shaped cloud topology: `machines:` and `slots:` keys with a cloud
/// kind, which no JSON parse finds.
fn yaml_cloud_topology(text: &str) -> bool {
    let mut machines = false;
    let mut slots = false;
    let mut cloud = false;
    for line in text.lines() {
        let line = line.trim().to_ascii_lowercase();
        machines |= line.starts_with("machines:");
        slots |= line.starts_with("slots:");
        let kind = line
            .strip_prefix("kind:")
            .map(|v| v.trim().trim_matches(['"', '\'']));
        cloud |= kind == Some("cloud");
    }
    machines && slots && cloud
}

/// Findings for one committed file named `name` with `bytes`, whatever its
/// extension: every topology-shaped value its text holds, found by content
/// at any depth (a JSON document, JSON lines, a JSON object embedded in
/// other text, or a JSON document held in a string), a YAML-shaped cloud
/// topology, and the file itself if it is named like a topology. A cloud
/// kind, any placement key, or any disclosure fails (END-026). A file that
/// is not UTF-8 text is binary and is not searched.
#[must_use]
pub fn check_committed(name: &str, bytes: &[u8]) -> Vec<Finding> {
    let lower = name.to_ascii_lowercase();
    let named = lower.contains("multi-node-topology") || lower.contains("topology-cloud");
    let text = match std::str::from_utf8(bytes) {
        Ok(text) if !text.contains('\0') => text,
        _ => {
            return if named {
                vec![Finding::new(
                    FindingCode::Malformed,
                    "a committed topology description is not text",
                )]
            } else {
                Vec::new()
            };
        }
    };
    let mut out = Vec::new();
    if yaml_cloud_topology(text) {
        out.push(Finding::new(
            FindingCode::CommittedCloudTopology,
            "a YAML-shaped topology description of the cloud kind is committed",
        ));
    }
    let Some(values) = json_values(text) else {
        out.push(Finding::new(
            FindingCode::Malformed,
            "the file holds too many embedded JSON values to check",
        ));
        return out;
    };
    let whole = serde_json::from_str::<Value>(text).ok();
    if named && whole.is_none() {
        out.push(Finding::new(
            FindingCode::Malformed,
            "a committed topology description does not parse",
        ));
        return out;
    }
    let mut found = Vec::new();
    for value in &values {
        if !topologies(value, 0, 0, &mut found) {
            out.push(Finding::new(
                FindingCode::Malformed,
                "the file nests too deeply, or holds too many topology-shaped values, to check",
            ));
            break;
        }
    }
    if let Some(whole) = whole
        && named
        && !found.contains(&whole)
    {
        found.insert(0, whole);
    }
    for topology in &found {
        out.extend(check_topology_value(&lower, topology));
    }
    out
}

fn check_topology_value(name: &str, value: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    if value.get("kind").and_then(Value::as_str) == Some("cloud") || name.contains("topology-cloud")
    {
        out.push(Finding::new(
            FindingCode::CommittedCloudTopology,
            "a topology description of the cloud kind is committed",
        ));
    }
    let mut keys = Vec::new();
    placement_keys(value, &mut keys);
    for key in keys {
        out.push(Finding::new(
            FindingCode::CommittedCloudTopology,
            format!("a committed topology carries the placement field {key:.64}"),
        ));
    }
    out.extend(disclosure::scan(value));
    if out.is_empty() {
        match serde_json::from_value::<Topology>(value.clone()) {
            Ok(topology) => out.extend(topology.structural_findings(false)),
            Err(_) => out.push(Finding::new(
                FindingCode::Malformed,
                "a committed topology description is not a v1 topology",
            )),
        }
    }
    out
}

fn placement_keys(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, inner) in map {
                if PLACEMENT_KEYS.contains(&key.to_ascii_lowercase().as_str()) && out.len() < 16 {
                    let mut key = key.clone();
                    super::truncate(&mut key, MAX_ID);
                    out.push(key);
                }
                placement_keys(inner, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                placement_keys(item, out);
            }
        }
        _ => {}
    }
}
