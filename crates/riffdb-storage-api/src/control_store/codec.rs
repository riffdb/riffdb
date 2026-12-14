//! Versioned, canonical encoding of the control store records.
//!
//! A record is one version byte followed by the Protobuf message. Decoding
//! refuses an unknown version, a record over the bound, any field or oneof
//! member outside the message (the re-encoded bytes must equal the input), and
//! any value outside the closed sets, so no other entry kind decodes
//! (CPC-002).

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use riffdb_proto::control::v1 as wire;
use riffdb_types::{DatabaseId, LeadershipEpochV1};

use super::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlDesignatePrimaryV1, ControlDesignationAnchorV1, ControlDesignationKindV1,
    ControlDesignationLinkV1, ControlEntryPayloadV1, ControlInitialMembershipV1, ControlLogEntryV1,
    ControlLogIdV1, ControlMemberRoleV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    ControlPeerHighWaterV1, ControlReplicationPolicyV1, ControlSnapshotV1, ControlStateMachineV1,
    ControlStoreIdentityV1, ControlVoteV1, MAX_CONTROL_CONFIGURATIONS_V1, MAX_CONTROL_MEMBERS_V1,
    MAX_CONTROL_RECORD_BYTES_V1, MAX_CONTROL_SNAPSHOT_ID_BYTES_V1, MAX_DESIGNATION_CHAIN_V1,
};

/// The only control record version.
pub const CONTROL_RECORD_VERSION_V1: u8 = 1;

/// A control record that cannot be encoded or decoded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlCodecError {
    /// Unknown record version.
    IncompatibleVersion,
    /// Over the record bound.
    LimitExceeded,
    /// Malformed, non-canonical, or outside the closed sets.
    Invalid,
}

impl std::fmt::Display for ControlCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::IncompatibleVersion => "control record version is unsupported",
            Self::LimitExceeded => "control record exceeds its bound",
            Self::Invalid => "control record is invalid",
        })
    }
}

impl std::error::Error for ControlCodecError {}

type Result<T> = std::result::Result<T, ControlCodecError>;

fn encode<M: Message>(message: &M) -> Result<Vec<u8>> {
    let length = message.encoded_len();
    if length.saturating_add(1) > MAX_CONTROL_RECORD_BYTES_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    let mut bytes = Vec::with_capacity(length + 1);
    bytes.push(CONTROL_RECORD_VERSION_V1);
    message
        .encode(&mut bytes)
        .map_err(|_| ControlCodecError::Invalid)?;
    Ok(bytes)
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M> {
    if bytes.len() > MAX_CONTROL_RECORD_BYTES_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    let (&version, body) = bytes.split_first().ok_or(ControlCodecError::Invalid)?;
    if version != CONTROL_RECORD_VERSION_V1 {
        return Err(ControlCodecError::IncompatibleVersion);
    }
    let message = M::decode(body).map_err(|_| ControlCodecError::Invalid)?;
    if message.encode_to_vec() != body {
        return Err(ControlCodecError::Invalid);
    }
    Ok(message)
}

fn require<T>(value: Option<T>) -> Result<T> {
    value.ok_or(ControlCodecError::Invalid)
}

fn fixed<const N: usize>(bytes: Vec<u8>) -> Result<[u8; N]> {
    bytes.try_into().map_err(|_| ControlCodecError::Invalid)
}

fn node(value: u64) -> Result<ControlNodeIdV1> {
    require(ControlNodeIdV1::new(value))
}

fn cluster(bytes: Vec<u8>) -> Result<ControlClusterIdV1> {
    require(ControlClusterIdV1::new(fixed(bytes)?))
}

fn log_id_to_wire(id: ControlLogIdV1) -> wire::ControlLogIdV1 {
    wire::ControlLogIdV1 {
        term: id.term,
        index: id.index,
    }
}

fn log_id_from_wire(id: Option<wire::ControlLogIdV1>) -> Option<ControlLogIdV1> {
    id.map(|id| ControlLogIdV1 {
        term: id.term,
        index: id.index,
    })
}

fn policy_to_wire(policy: ControlReplicationPolicyV1) -> wire::ControlReplicationPolicyV1 {
    let mode = match policy.mode {
        ControlAcknowledgementModeV1::Local => wire::ControlAcknowledgementModeV1::Local,
        ControlAcknowledgementModeV1::Quorum => wire::ControlAcknowledgementModeV1::Quorum,
    };
    wire::ControlReplicationPolicyV1 {
        mode: mode.into(),
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    }
}

fn policy_from_wire(
    policy: wire::ControlReplicationPolicyV1,
) -> Result<ControlReplicationPolicyV1> {
    let mode = match wire::ControlAcknowledgementModeV1::try_from(policy.mode) {
        Ok(wire::ControlAcknowledgementModeV1::Local) => ControlAcknowledgementModeV1::Local,
        Ok(wire::ControlAcknowledgementModeV1::Quorum) => ControlAcknowledgementModeV1::Quorum,
        _ => return Err(ControlCodecError::Invalid),
    };
    Ok(ControlReplicationPolicyV1 {
        mode,
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    })
}

fn init_to_wire(init: &ControlClusterInitV1) -> wire::ControlClusterInitV1 {
    wire::ControlClusterInitV1 {
        database_id: init.database_id.as_bytes().to_vec(),
        cluster_id: init.cluster_id.as_bytes().to_vec(),
        epoch_base: init.epoch_base,
        policy: Some(policy_to_wire(init.policy)),
    }
}

fn init_from_wire(init: wire::ControlClusterInitV1) -> Result<ControlClusterInitV1> {
    Ok(ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes(fixed(init.database_id)?)
            .map_err(|_| ControlCodecError::Invalid)?,
        cluster_id: cluster(init.cluster_id)?,
        epoch_base: init.epoch_base,
        policy: policy_from_wire(require(init.policy)?)?,
    })
}

fn membership_to_wire(membership: &ControlMembershipV1) -> wire::ControlMembershipV1 {
    wire::ControlMembershipV1 {
        configurations: membership
            .configurations()
            .iter()
            .map(|config| wire::ControlVoterConfigurationV1 {
                voters: config.iter().map(|voter| voter.get()).collect(),
            })
            .collect(),
        members: membership
            .members()
            .iter()
            .map(|(id, member)| {
                let role = match membership.role(*id) {
                    Some(ControlMemberRoleV1::Voter) => wire::ControlMemberRoleV1::Voter,
                    _ => wire::ControlMemberRoleV1::Learner,
                };
                wire::ControlMemberV1 {
                    node_id: id.get(),
                    endpoint: member.endpoint.clone(),
                    tls_identity: member.tls_identity.clone(),
                    registration_hold: member
                        .registration_hold
                        .map(|hold| hold.to_vec())
                        .unwrap_or_default(),
                    role: role.into(),
                }
            })
            .collect(),
    }
}

fn membership_from_wire(membership: wire::ControlMembershipV1) -> Result<ControlMembershipV1> {
    if membership.configurations.len() > MAX_CONTROL_CONFIGURATIONS_V1
        || membership.members.len() > MAX_CONTROL_MEMBERS_V1
    {
        return Err(ControlCodecError::LimitExceeded);
    }
    let mut configurations = Vec::with_capacity(membership.configurations.len());
    for config in membership.configurations {
        let mut voters = BTreeSet::new();
        let mut previous = None;
        for voter in config.voters {
            // Canonical: strictly ascending, so no duplicate voter decodes.
            if previous.is_some_and(|previous| previous >= voter) {
                return Err(ControlCodecError::Invalid);
            }
            previous = Some(voter);
            voters.insert(node(voter)?);
        }
        configurations.push(voters);
    }
    let mut members = BTreeMap::new();
    let mut roles = Vec::with_capacity(membership.members.len());
    let mut previous = None;
    for member in membership.members {
        if previous.is_some_and(|previous| previous >= member.node_id) {
            return Err(ControlCodecError::Invalid);
        }
        previous = Some(member.node_id);
        let id = node(member.node_id)?;
        let role = match wire::ControlMemberRoleV1::try_from(member.role) {
            Ok(wire::ControlMemberRoleV1::Voter) => ControlMemberRoleV1::Voter,
            Ok(wire::ControlMemberRoleV1::Learner) => ControlMemberRoleV1::Learner,
            _ => return Err(ControlCodecError::Invalid),
        };
        let registration_hold = if member.registration_hold.is_empty() {
            None
        } else {
            let hold: [u8; 16] = fixed(member.registration_hold)?;
            if hold == [0; 16] {
                return Err(ControlCodecError::Invalid);
            }
            Some(hold)
        };
        roles.push((id, role));
        members.insert(
            id,
            ControlMemberV1 {
                endpoint: member.endpoint,
                tls_identity: member.tls_identity,
                registration_hold,
            },
        );
    }
    let membership = ControlMembershipV1::new(configurations, members)?;
    // The recorded role must be the one the configurations give.
    if roles
        .into_iter()
        .any(|(id, role)| membership.role(id) != Some(role))
    {
        return Err(ControlCodecError::Invalid);
    }
    Ok(membership)
}

fn designation_to_wire(designation: &ControlDesignatePrimaryV1) -> wire::ControlDesignatePrimaryV1 {
    let kind = match designation.kind {
        ControlDesignationKindV1::Fork => wire::ControlDesignationKindV1::Fork,
        ControlDesignationKindV1::Continue => wire::ControlDesignationKindV1::Continue,
    };
    wire::ControlDesignatePrimaryV1 {
        node_id: designation.node_id.get(),
        epoch: designation.epoch.get(),
        kind: kind.into(),
        anchor: Some(wire::ControlDesignationAnchorV1 {
            leadership_epoch: designation.anchor.leadership_epoch,
            transaction_sequence: designation.anchor.transaction_sequence,
            history_incarnation: designation.anchor.history_incarnation,
            history_hash: designation.anchor.history_hash.to_vec(),
        }),
        policy: Some(policy_to_wire(designation.policy)),
        reports_digest: designation.reports_digest.to_vec(),
        accepted_loss: designation.accepted_loss,
    }
}

fn designation_from_wire(
    designation: wire::ControlDesignatePrimaryV1,
) -> Result<ControlDesignatePrimaryV1> {
    let kind = match wire::ControlDesignationKindV1::try_from(designation.kind) {
        Ok(wire::ControlDesignationKindV1::Fork) => ControlDesignationKindV1::Fork,
        Ok(wire::ControlDesignationKindV1::Continue) => ControlDesignationKindV1::Continue,
        _ => return Err(ControlCodecError::Invalid),
    };
    let anchor = require(designation.anchor)?;
    Ok(ControlDesignatePrimaryV1 {
        node_id: node(designation.node_id)?,
        epoch: require(LeadershipEpochV1::new(designation.epoch))?,
        kind,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: anchor.leadership_epoch,
            transaction_sequence: anchor.transaction_sequence,
            history_incarnation: anchor.history_incarnation,
            history_hash: fixed(anchor.history_hash)?,
        },
        policy: policy_from_wire(require(designation.policy)?)?,
        reports_digest: fixed(designation.reports_digest)?,
        accepted_loss: designation.accepted_loss,
    })
}

fn link_to_wire(link: &ControlDesignationLinkV1) -> wire::ControlDesignationLinkV1 {
    let designation = designation_to_wire(&ControlDesignatePrimaryV1 {
        node_id: link.node_id,
        epoch: link.epoch,
        kind: link.kind,
        anchor: link.anchor,
        policy: link.policy,
        reports_digest: [0; 32],
        accepted_loss: false,
    });
    wire::ControlDesignationLinkV1 {
        node_id: designation.node_id,
        epoch: designation.epoch,
        kind: designation.kind,
        anchor: designation.anchor,
        policy: designation.policy,
    }
}

fn link_from_wire(link: wire::ControlDesignationLinkV1) -> Result<ControlDesignationLinkV1> {
    let designation = designation_from_wire(wire::ControlDesignatePrimaryV1 {
        node_id: link.node_id,
        epoch: link.epoch,
        kind: link.kind,
        anchor: link.anchor,
        policy: link.policy,
        reports_digest: vec![0; 32],
        accepted_loss: false,
    })?;
    Ok(ControlDesignationLinkV1::of(&designation))
}

/// A chain decodes only bounded, in strictly increasing epoch order, and
/// ending at the latest designation (or empty without one).
fn chain_from_wire(
    chain: Vec<wire::ControlDesignationLinkV1>,
    latest: Option<&ControlDesignatePrimaryV1>,
) -> Result<Vec<ControlDesignationLinkV1>> {
    if chain.len() > MAX_DESIGNATION_CHAIN_V1 {
        return Err(ControlCodecError::Invalid);
    }
    let chain = chain
        .into_iter()
        .map(link_from_wire)
        .collect::<Result<Vec<_>>>()?;
    if chain.windows(2).any(|pair| pair[0].epoch >= pair[1].epoch)
        || chain.last().copied() != latest.map(ControlDesignationLinkV1::of)
    {
        return Err(ControlCodecError::Invalid);
    }
    Ok(chain)
}

fn entry_to_wire(entry: &ControlLogEntryV1) -> wire::ControlLogEntryV1 {
    use wire::control_log_entry_v1::Payload;
    let payload = match &entry.payload {
        ControlEntryPayloadV1::Blank => Payload::Blank(wire::ControlBlankV1 {}),
        ControlEntryPayloadV1::ClusterInit(init) => Payload::ClusterInit(init_to_wire(init)),
        ControlEntryPayloadV1::ReplicationPolicy(policy) => {
            Payload::ReplicationPolicy(policy_to_wire(*policy))
        }
        ControlEntryPayloadV1::Membership(membership) => {
            Payload::Membership(membership_to_wire(membership))
        }
        ControlEntryPayloadV1::DesignatePrimary(designation) => {
            Payload::DesignatePrimary(designation_to_wire(designation))
        }
    };
    wire::ControlLogEntryV1 {
        term: entry.log_id.term,
        index: entry.log_id.index,
        payload: Some(payload),
    }
}

fn entry_from_wire(entry: wire::ControlLogEntryV1) -> Result<ControlLogEntryV1> {
    use wire::control_log_entry_v1::Payload;
    let payload = match require(entry.payload)? {
        Payload::Blank(wire::ControlBlankV1 {}) => ControlEntryPayloadV1::Blank,
        Payload::ClusterInit(init) => ControlEntryPayloadV1::ClusterInit(init_from_wire(init)?),
        Payload::ReplicationPolicy(policy) => {
            ControlEntryPayloadV1::ReplicationPolicy(policy_from_wire(policy)?)
        }
        Payload::Membership(membership) => {
            ControlEntryPayloadV1::Membership(membership_from_wire(membership)?)
        }
        Payload::DesignatePrimary(designation) => {
            ControlEntryPayloadV1::DesignatePrimary(designation_from_wire(designation)?)
        }
    };
    Ok(ControlLogEntryV1 {
        log_id: ControlLogIdV1 {
            term: entry.term,
            index: entry.index,
        },
        payload,
    })
}

fn state_to_wire(state: &ControlStateMachineV1) -> wire::ControlStateMachineV1 {
    wire::ControlStateMachineV1 {
        last_applied: state.last_applied.map(log_id_to_wire),
        membership_log_id: state.membership_log_id.map(log_id_to_wire),
        membership: Some(membership_to_wire(&state.membership)),
        cluster_init: state.cluster_init.as_ref().map(init_to_wire),
        policy: state.policy.map(policy_to_wire),
        designation_log_id: state.designation_log_id.map(log_id_to_wire),
        designation: state.designation.as_ref().map(designation_to_wire),
        refused_entries: state.refused_entries,
        designation_chain: state.designation_chain.iter().map(link_to_wire).collect(),
    }
}

fn state_from_wire(state: wire::ControlStateMachineV1) -> Result<ControlStateMachineV1> {
    let designation = state.designation.map(designation_from_wire).transpose()?;
    let designation_log_id = log_id_from_wire(state.designation_log_id);
    if designation.is_some() != designation_log_id.is_some() {
        return Err(ControlCodecError::Invalid);
    }
    let designation_chain = chain_from_wire(state.designation_chain, designation.as_ref())?;
    Ok(ControlStateMachineV1 {
        last_applied: log_id_from_wire(state.last_applied),
        membership_log_id: log_id_from_wire(state.membership_log_id),
        membership: membership_from_wire(require(state.membership)?)?,
        cluster_init: state.cluster_init.map(init_from_wire).transpose()?,
        policy: state.policy.map(policy_from_wire).transpose()?,
        designation_log_id,
        designation,
        refused_entries: state.refused_entries,
        designation_chain,
    })
}

/// Encodes one control log entry.
pub fn encode_control_log_entry(entry: &ControlLogEntryV1) -> Result<Vec<u8>> {
    encode(&entry_to_wire(entry))
}

/// Decodes one control log entry of the closed set.
pub fn decode_control_log_entry(bytes: &[u8]) -> Result<ControlLogEntryV1> {
    entry_from_wire(decode(bytes)?)
}

/// Encodes a committed or purged position.
pub fn encode_control_log_id(id: ControlLogIdV1) -> Result<Vec<u8>> {
    encode(&log_id_to_wire(id))
}

/// Decodes a committed or purged position.
pub fn decode_control_log_id(bytes: &[u8]) -> Result<ControlLogIdV1> {
    require(log_id_from_wire(Some(decode(bytes)?)))
}

/// Encodes the persisted vote.
pub fn encode_control_vote(vote: &ControlVoteV1) -> Result<Vec<u8>> {
    encode(&wire::ControlVoteV1 {
        term: vote.term,
        node_id: vote.node_id.get(),
        committed: vote.committed,
    })
}

/// Decodes the persisted vote.
pub fn decode_control_vote(bytes: &[u8]) -> Result<ControlVoteV1> {
    let vote: wire::ControlVoteV1 = decode(bytes)?;
    Ok(ControlVoteV1 {
        term: vote.term,
        node_id: node(vote.node_id)?,
        committed: vote.committed,
    })
}

/// Encodes the store identity.
pub fn encode_control_identity(identity: &ControlStoreIdentityV1) -> Result<Vec<u8>> {
    encode(&wire::ControlIdentityV1 {
        node_id: identity.node_id.get(),
        cluster_id: identity.cluster_id.as_bytes().to_vec(),
    })
}

/// Decodes the store identity.
pub fn decode_control_identity(bytes: &[u8]) -> Result<ControlStoreIdentityV1> {
    let identity: wire::ControlIdentityV1 = decode(bytes)?;
    Ok(ControlStoreIdentityV1 {
        node_id: node(identity.node_id)?,
        cluster_id: cluster(identity.cluster_id)?,
    })
}

/// Encodes the applied control state.
pub fn encode_control_state_machine(state: &ControlStateMachineV1) -> Result<Vec<u8>> {
    encode(&state_to_wire(state))
}

/// Decodes the applied control state.
pub fn decode_control_state_machine(bytes: &[u8]) -> Result<ControlStateMachineV1> {
    state_from_wire(decode(bytes)?)
}

/// Encodes a joining node's initial membership.
pub fn encode_control_initial_membership(initial: &ControlInitialMembershipV1) -> Result<Vec<u8>> {
    if initial.membership.configurations().is_empty() {
        return Err(ControlCodecError::Invalid);
    }
    encode(&wire::ControlInitialMembershipV1 {
        cluster_id: initial.cluster_id.as_bytes().to_vec(),
        membership: Some(membership_to_wire(&initial.membership)),
    })
}

/// Decodes a joining node's initial membership. A membership with no voter
/// configuration is refused: a node joins a cluster that has voters.
pub fn decode_control_initial_membership(bytes: &[u8]) -> Result<ControlInitialMembershipV1> {
    let initial: wire::ControlInitialMembershipV1 = decode(bytes)?;
    let membership = membership_from_wire(require(initial.membership)?)?;
    if membership.configurations().is_empty() {
        return Err(ControlCodecError::Invalid);
    }
    Ok(ControlInitialMembershipV1 {
        cluster_id: cluster(initial.cluster_id)?,
        membership,
    })
}

/// Encodes a snapshot.
pub fn encode_control_snapshot(snapshot: &ControlSnapshotV1) -> Result<Vec<u8>> {
    if snapshot.snapshot_id.len() > MAX_CONTROL_SNAPSHOT_ID_BYTES_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    encode(&wire::ControlSnapshotV1 {
        last_log_id: snapshot.last_log_id.map(log_id_to_wire),
        snapshot_id: snapshot.snapshot_id.clone(),
        state: Some(state_to_wire(&snapshot.state)),
    })
}

/// Decodes a snapshot.
pub fn decode_control_snapshot(bytes: &[u8]) -> Result<ControlSnapshotV1> {
    let snapshot: wire::ControlSnapshotV1 = decode(bytes)?;
    if snapshot.snapshot_id.len() > MAX_CONTROL_SNAPSHOT_ID_BYTES_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    let last_log_id = log_id_from_wire(snapshot.last_log_id);
    let state = state_from_wire(require(snapshot.state)?)?;
    if state.last_applied != last_log_id {
        return Err(ControlCodecError::Invalid);
    }
    Ok(ControlSnapshotV1 {
        last_log_id,
        snapshot_id: snapshot.snapshot_id,
        state,
    })
}

/// Encodes the monotonic rollback counter (version byte + u64 LE, 9 bytes).
#[must_use]
pub fn encode_control_rollback_counter(counter: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + 8);
    bytes.push(CONTROL_RECORD_VERSION_V1);
    bytes.extend_from_slice(&counter.to_le_bytes());
    bytes
}

/// Decodes the monotonic rollback counter.
pub fn decode_control_rollback_counter(bytes: &[u8]) -> Result<u64> {
    let Some((&version, rest)) = bytes.split_first() else {
        return Err(ControlCodecError::Invalid);
    };
    if version != CONTROL_RECORD_VERSION_V1 {
        return Err(ControlCodecError::IncompatibleVersion);
    }
    let array: [u8; 8] = rest.try_into().map_err(|_| ControlCodecError::Invalid)?;
    Ok(u64::from_le_bytes(array))
}

const PEER_HIGH_WATER_ENTRY_BYTES: usize = 5 * 8;

/// Encodes the bounded per-member peer high-water map canonically ordered by
/// `ControlNodeIdV1`.
pub fn encode_control_peer_high_water(
    map: &BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
) -> Result<Vec<u8>> {
    if map.len() > MAX_CONTROL_MEMBERS_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    let count = u32::try_from(map.len()).map_err(|_| ControlCodecError::LimitExceeded)?;
    let mut bytes = Vec::with_capacity(1 + 4 + map.len() * PEER_HIGH_WATER_ENTRY_BYTES);
    bytes.push(CONTROL_RECORD_VERSION_V1);
    bytes.extend_from_slice(&count.to_le_bytes());
    for (&node_id, mark) in map {
        bytes.extend_from_slice(&node_id.get().to_le_bytes());
        bytes.extend_from_slice(&mark.rollback_counter.to_le_bytes());
        bytes.extend_from_slice(&mark.voted_term.to_le_bytes());
        bytes.extend_from_slice(&mark.acked_epoch.to_le_bytes());
        bytes.extend_from_slice(&mark.acked_sequence.to_le_bytes());
    }
    Ok(bytes)
}

/// Decodes the bounded per-member peer high-water map, enforcing strict
/// ascending `ControlNodeIdV1` order, exact length, and `MAX_CONTROL_MEMBERS_V1`.
pub fn decode_control_peer_high_water(
    bytes: &[u8],
) -> Result<BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>> {
    let Some((&version, rest)) = bytes.split_first() else {
        return Err(ControlCodecError::Invalid);
    };
    if version != CONTROL_RECORD_VERSION_V1 {
        return Err(ControlCodecError::IncompatibleVersion);
    }
    if rest.len() < 4 {
        return Err(ControlCodecError::Invalid);
    }
    let (count_bytes, mut body) = rest.split_at(4);
    let count = u32::from_le_bytes(
        count_bytes
            .try_into()
            .map_err(|_| ControlCodecError::Invalid)?,
    ) as usize;
    if count > MAX_CONTROL_MEMBERS_V1 {
        return Err(ControlCodecError::LimitExceeded);
    }
    if body.len() != count * PEER_HIGH_WATER_ENTRY_BYTES {
        return Err(ControlCodecError::Invalid);
    }
    let mut map = BTreeMap::new();
    let mut prev: Option<ControlNodeIdV1> = None;
    for _ in 0..count {
        let take_u64 = |slice: &mut &[u8]| -> Result<u64> {
            let (head, tail) = slice.split_at(8);
            *slice = tail;
            Ok(u64::from_le_bytes(
                head.try_into().map_err(|_| ControlCodecError::Invalid)?,
            ))
        };
        let node_id =
            ControlNodeIdV1::new(take_u64(&mut body)?).ok_or(ControlCodecError::Invalid)?;
        if prev.is_some_and(|previous| node_id <= previous) {
            return Err(ControlCodecError::Invalid);
        }
        prev = Some(node_id);
        let mark = ControlPeerHighWaterV1 {
            rollback_counter: take_u64(&mut body)?,
            voted_term: take_u64(&mut body)?,
            acked_epoch: take_u64(&mut body)?,
            acked_sequence: take_u64(&mut body)?,
        };
        map.insert(node_id, mark);
    }
    Ok(map)
}
