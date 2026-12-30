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

/// Whether `value` looks like a whole topology description: it names the
/// topology schema, or has `machines` and `slots` arrays.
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

/// Fields only a topology's machines, disks, or cloud placement carry: a
/// value holding one is a fragment of a topology wherever it sits, so a
/// description split into pieces is still found piece by piece.
const DISTINCTIVE_KEYS: &[&str] = &[
    "data_disk",
    "device_mapper",
    "disk_resource",
    "data_device",
    "memory_gib",
];

/// Whether `value` is a fragment of a topology: an object carrying one of
/// [`DISTINCTIVE_KEYS`], or a `cloud` placement object.
fn looks_like_fragment(value: &Value) -> bool {
    value.as_object().is_some_and(|object| {
        object
            .keys()
            .any(|k| DISTINCTIVE_KEYS.contains(&k.to_ascii_lowercase().as_str()))
            || object.get("cloud").is_some_and(Value::is_object)
    })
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

/// How many encodings (a JSON document held in a string, base64, gzip or
/// zlib, UTF-16) the content search decodes inside one another.
const MAX_DECODE_DEPTH: usize = 4;
/// The most JSON value starts the embedded search tries in one text.
const MAX_EMBEDDED_STARTS: usize = 1 << 16;
/// The most bytes all decoding of one committed file may produce.
const DECODE_BUDGET: usize = 64 << 20;
/// The shortest string the search tries as base64.
const MIN_BASE64: usize = 16;

/// Every topology-shaped value in `value`, whole or a fragment, at any depth
/// up to the bound, decoding a string that holds a JSON object or array as
/// a document of its own and collecting a string that decodes from base64
/// into `payloads` (each to [`MAX_DECODE_DEPTH`]).
fn topologies(
    value: &Value,
    depth: usize,
    decoded: usize,
    out: &mut Vec<Value>,
    payloads: &mut Vec<Vec<u8>>,
) -> bool {
    if depth > MAX_SEARCH_DEPTH || out.len() > MAX_FOUND {
        return false;
    }
    if looks_like_topology(value) || looks_like_fragment(value) {
        out.push(value.clone());
    }
    match value {
        Value::Object(map) => map
            .values()
            .all(|v| topologies(v, depth + 1, decoded, out, payloads)),
        Value::Array(items) => items
            .iter()
            .all(|v| topologies(v, depth + 1, decoded, out, payloads)),
        Value::String(text) => {
            let trimmed = text.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                return match serde_json::from_str::<Value>(text) {
                    Ok(inner) if decoded < MAX_DECODE_DEPTH => {
                        topologies(&inner, depth + 1, decoded + 1, out, payloads)
                    }
                    Ok(_) => false,
                    Err(_) => true,
                };
            }
            if let Some(bytes) = base64_payload(text) {
                payloads.push(bytes);
            }
            true
        }
        _ => true,
    }
}

/// The bytes `text` decodes to as base64 (standard or URL-safe, padded or
/// not, whitespace ignored), when it is long enough and every character is
/// of the alphabet, and the bytes are worth searching: compressed, UTF-16,
/// or UTF-8 text. A hex digest decodes to noise and is dropped.
fn base64_payload(text: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    let compact = text
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect::<Vec<_>>();
    if compact.len() < MIN_BASE64
        || !compact
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'-' | b'_' | b'='))
    {
        return None;
    }
    let unpadded = compact
        .iter()
        .rposition(|b| *b != b'=')
        .map_or(&compact[..0], |end| &compact[..=end]);
    if unpadded.contains(&b'=') {
        return None;
    }
    let url = unpadded.iter().any(|b| matches!(b, b'-' | b'_'));
    let engine = if url {
        base64::engine::general_purpose::URL_SAFE_NO_PAD
    } else {
        base64::engine::general_purpose::STANDARD_NO_PAD
    };
    let bytes = engine.decode(unpadded).ok()?;
    let worth = super::inflate::is_gzip(&bytes)
        || super::inflate::is_zlib(&bytes)
        || utf16_text(&bytes).is_some()
        || std::str::from_utf8(&bytes).is_ok_and(|t| !t.contains('\0'));
    worth.then_some(bytes)
}

/// `bytes` as text when they are UTF-16: a byte-order mark, or the null
/// pattern of ASCII text in UTF-16 (one byte of each pair zero).
fn utf16_text(bytes: &[u8]) -> Option<String> {
    let (little, body) = match bytes {
        [0xff, 0xfe, rest @ ..] => (true, rest),
        [0xfe, 0xff, rest @ ..] => (false, rest),
        _ => {
            let sample = &bytes[..bytes.len().min(512) & !1];
            if sample.len() < 8 {
                return None;
            }
            let pairs = sample.len() / 2;
            let zero_odd = sample
                .iter()
                .skip(1)
                .step_by(2)
                .filter(|b| **b == 0)
                .count();
            let zero_even = sample.iter().step_by(2).filter(|b| **b == 0).count();
            if zero_odd * 10 >= pairs * 9 && zero_even * 10 <= pairs {
                (true, bytes)
            } else if zero_even * 10 >= pairs * 9 && zero_odd * 10 <= pairs {
                (false, bytes)
            } else {
                return None;
            }
        }
    };
    let units = body.chunks_exact(2).map(|pair| {
        if little {
            u16::from_le_bytes([pair[0], pair[1]])
        } else {
            u16::from_be_bytes([pair[0], pair[1]])
        }
    });
    Some(
        char::decode_utf16(units)
            .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect(),
    )
}

/// The JSON values a text holds: the whole text, else each line that
/// parses (JSON Lines), and, when the text mentions a topology's fields,
/// every JSON object embedded anywhere in it. `None` when the embedded
/// search exceeds its bound.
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
    let lower = text.to_ascii_lowercase();
    let mentions = (lower.contains("machines") && lower.contains("slots"))
        || DISTINCTIVE_KEYS.iter().any(|k| lower.contains(k));
    if mentions {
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

/// A line's key and literal value, for `key: value` (YAML) or `key = value`
/// (TOML), with list dashes, quotes, and table brackets removed. A value
/// counts only if it is a literal: a quoted string, or a bare token, then
/// at most a comma, to the end of the line; code such as
/// `field: format!(..)` or `field: "x".into()` is not one.
fn key_value(line: &str) -> Option<(String, Option<String>)> {
    let line = line.trim().trim_start_matches('-').trim();
    if let Some(header) = line.strip_prefix('[') {
        let header = header.trim_start_matches('[').trim_end_matches(']').trim();
        let key = header
            .split('.')
            .next()
            .unwrap_or(header)
            .trim_matches(['"', '\'']);
        return Some((key.to_ascii_lowercase(), None));
    }
    let split = line.find([':', '='])?;
    let key = line[..split].trim().trim_matches(['"', '\'']);
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    let rest = line[split + 1..].trim().trim_end_matches(',').trim();
    let literal = if let Some(quoted) = rest.strip_prefix('"') {
        quoted
            .strip_suffix('"')
            .filter(|inner| !inner.contains('"'))
    } else if let Some(quoted) = rest.strip_prefix('\'') {
        quoted
            .strip_suffix('\'')
            .filter(|inner| !inner.contains('\''))
    } else if !rest.is_empty()
        && rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
    {
        Some(rest)
    } else {
        None
    };
    Some((key.to_ascii_lowercase(), literal.map(str::to_owned)))
}

/// Findings for a text-shaped topology that no JSON parse finds (YAML,
/// TOML, or anything keyed line by line): a literal value under a cloud
/// placement key, or a cloud kind beside any topology field.
fn line_topology(text: &str, out: &mut Vec<Finding>) {
    let mut cloud = false;
    let mut topology_field = false;
    let mut placement = false;
    for line in text.lines() {
        let Some((key, value)) = key_value(line) else {
            continue;
        };
        let value = value.as_deref();
        match key.as_str() {
            "kind" => cloud |= value.is_some_and(|v| v.eq_ignore_ascii_case("cloud")),
            "disk_resource" | "data_device" => placement |= value.is_some(),
            "machines" | "slots" | "links" | "data_disk" | "device_mapper" | "memory_gib"
            | "shape" => topology_field = true,
            _ => {}
        }
    }
    if placement {
        out.push(Finding::new(
            FindingCode::CommittedCloudTopology,
            "a committed file carries a cloud placement field with a value",
        ));
    }
    if cloud && topology_field {
        out.push(Finding::new(
            FindingCode::CommittedCloudTopology,
            "a line-keyed topology description of the cloud kind is committed",
        ));
    }
}

/// Findings for one committed file named `name` with `bytes`, whatever its
/// extension or encoding. Gzip and zlib are decompressed, UTF-16 is
/// decoded, base64 is decoded as a whole file and as any JSON string value,
/// and a JSON document held in a string is parsed, each to
/// `MAX_DECODE_DEPTH` and `DECODE_BUDGET` in all. Every topology-shaped
/// value the text holds is found by content at any depth (a JSON document,
/// JSON lines, a JSON object embedded in other text), as is a whole object
/// or a fragment (a machine, a disk, a placement); a YAML- or TOML-keyed
/// one is found by its fields. A cloud kind, any placement key, or any
/// disclosure fails (END-026). A file that decodes to no text is binary and
/// is not searched. A topology split across files, each piece carrying no
/// distinctive field, is not found: a residual hazard.
#[must_use]
pub fn check_committed(name: &str, bytes: &[u8]) -> Vec<Finding> {
    let lower = name.to_ascii_lowercase();
    let named = lower.contains("multi-node-topology") || lower.contains("topology-cloud");
    let mut budget = DECODE_BUDGET;
    let mut out = Vec::new();
    check_bytes(&lower, named, bytes, 0, &mut budget, &mut out);
    out
}

fn check_bytes(
    lower: &str,
    named: bool,
    bytes: &[u8],
    depth: usize,
    budget: &mut usize,
    out: &mut Vec<Finding>,
) {
    use super::inflate::{InflateError, gunzip, is_gzip, is_zlib, unzlib};
    if depth > MAX_DECODE_DEPTH {
        out.push(Finding::new(
            FindingCode::Malformed,
            "the file nests encodings past the check's bound",
        ));
        return;
    }
    let gzip = is_gzip(bytes);
    if gzip || is_zlib(bytes) {
        let limit = (*budget).min(usize::try_from(MAX_COMMITTED_BYTES).unwrap_or(usize::MAX));
        let decoded = if gzip {
            gunzip(bytes, limit)
        } else {
            unzlib(bytes, limit)
        };
        match decoded {
            Ok(decoded) => {
                *budget = budget.saturating_sub(decoded.len());
                check_bytes(lower, false, &decoded, depth + 1, budget, out);
                return;
            }
            Err(InflateError::TooLarge) => {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    "a compressed file decodes past the check's bound",
                ));
                return;
            }
            Err(InflateError::Malformed) if gzip => {
                out.push(Finding::new(
                    FindingCode::Malformed,
                    "a gzip file does not decode",
                ));
                return;
            }
            // Text that merely begins like a zlib header.
            Err(InflateError::Malformed) => {}
        }
    }
    let text = match utf16_text(bytes) {
        Some(text) => std::borrow::Cow::Owned(text),
        None => match std::str::from_utf8(bytes) {
            Ok(text) if !text.contains('\0') => std::borrow::Cow::Borrowed(text),
            _ => {
                if named {
                    out.push(Finding::new(
                        FindingCode::Malformed,
                        "a committed topology description is not text",
                    ));
                }
                return;
            }
        },
    };
    check_text(lower, named, &text, depth, budget, out);
}

fn check_text(
    lower: &str,
    named: bool,
    text: &str,
    depth: usize,
    budget: &mut usize,
    out: &mut Vec<Finding>,
) {
    let whole = serde_json::from_str::<Value>(text).ok();
    // A strictly parsed Manifest (`deny_unknown_fields` on every struct)
    // legitimately pairs `topology.kind = "cloud"` with integer phase counts
    // (`phases[].machines`), which is not a line-keyed topology description.
    // All JSON/nested/base64/disclosure checks still run on it below.
    let is_manifest = whole
        .as_ref()
        .is_some_and(|v| serde_json::from_value::<super::manifest::Manifest>(v.clone()).is_ok());
    let is_redacted_evidence_shape = whole
        .as_ref()
        .is_some_and(|v| is_redacted_evidence_topology_shape(lower, v));
    if !is_manifest && !is_redacted_evidence_shape {
        line_topology(text, out);
    }
    if let Some(bytes) = base64_payload(text)
        && bytes.len() <= *budget
    {
        *budget -= bytes.len();
        check_bytes(lower, false, &bytes, depth + 1, budget, out);
    }
    let Some(values) = json_values(text) else {
        out.push(Finding::new(
            FindingCode::Malformed,
            "the file holds too many embedded JSON values to check",
        ));
        return;
    };
    if named && whole.is_none() {
        out.push(Finding::new(
            FindingCode::Malformed,
            "a committed topology description does not parse",
        ));
        return;
    }
    let mut found = Vec::new();
    let mut payloads = Vec::new();
    for value in &values {
        if !topologies(value, 0, 0, &mut found, &mut payloads) {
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
        out.extend(check_topology_value(lower, topology));
    }
    for payload in payloads {
        if payload.len() > *budget {
            out.push(Finding::new(
                FindingCode::Malformed,
                "the file decodes past the check's bound",
            ));
            return;
        }
        *budget -= payload.len();
        check_bytes(lower, false, &payload, depth + 1, budget, out);
    }
}

/// Returns true only for a committed slot-only redacted evidence
/// `topology-shape.json` under `release/evidence/multi-node-endurance/` that
/// carries zero placement keys, passes both disclosure layers, and validates
/// strictly as a placement-free `Topology` (`END-018`, `END-026`).
fn is_redacted_evidence_topology_shape(lower: &str, value: &Value) -> bool {
    if !(lower.ends_with("/topology-shape.json")
        && lower.contains("release/evidence/multi-node-endurance/"))
    {
        return false;
    }
    let mut keys = Vec::new();
    placement_keys(value, &mut keys);
    if !keys.is_empty() {
        return false;
    }
    if !disclosure::shape_findings(value).is_empty() || !disclosure::scan(value).is_empty() {
        return false;
    }
    serde_json::from_value::<Topology>(value.clone())
        .is_ok_and(|topology| topology.structural_findings(false).is_empty())
}

fn check_topology_value(name: &str, value: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    let redacted_evidence_shape = is_redacted_evidence_topology_shape(name, value);
    if (!redacted_evidence_shape && value.get("kind").and_then(Value::as_str) == Some("cloud"))
        || name.contains("topology-cloud")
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
    // A fragment is judged by its fields alone; a whole description must
    // also be a valid local topology.
    if out.is_empty() && looks_like_topology(value) {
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
