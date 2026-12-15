//! The OpenRaft type configuration and its conversion to RiffDB records.
//!
//! Nothing here leaves the crate: control records are RiffDB types, and these
//! conversions are the only place an OpenRaft entry, vote or membership meets
//! them.

use std::collections::BTreeMap;
use std::fmt;
use std::io;

use openraft::EntryPayload;
use openraft::impls::leader_id_std::LeaderId;
use openraft::type_config::alias::{EntryOf, LogIdOf, MembershipOf, VoteOf};
use openraft::vote::leader_id_std::CommittedLeaderId;
use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlApplyOutcomeV1, ControlClusterInitV1, ControlDesignatePrimaryV1, ControlEntryPayloadV1,
    ControlLogEntryV1, ControlLogIdV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    ControlReplicationPolicyV1, ControlVoteV1,
};

/// The application entries of the closed set. Blank and membership entries
/// are the library's own payloads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ControlCommand {
    ClusterInit(ControlClusterInitV1),
    ReplicationPolicy(ControlReplicationPolicyV1),
    DesignatePrimary(ControlDesignatePrimaryV1),
}

impl fmt::Display for ControlCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ClusterInit(_) => "cluster-init",
            Self::ReplicationPolicy(_) => "replication-policy",
            Self::DesignatePrimary(_) => "designate-primary",
        })
    }
}

openraft::declare_raft_types!(
    /// ADR-0387 decision 1: the standard leader id, one leader per term.
    /// ADR-0423 decision 3: runs over [`super::seam_rt::SeamOpenRaftRuntime`].
    pub(crate) ControlConfig:
        D = ControlCommand,
        R = ControlApplyOutcomeV1,
        NodeId = ControlNodeIdV1,
        Node = ControlMemberV1,
        Term = u64,
        LeaderId = LeaderId<u64, ControlNodeIdV1>,
        AsyncRuntime = super::seam_rt::SeamOpenRaftRuntime,
);

pub(crate) type Entry = EntryOf<ControlConfig>;
pub(crate) type LogId = LogIdOf<ControlConfig>;
pub(crate) type Vote = VoteOf<ControlConfig>;
pub(crate) type Membership = MembershipOf<ControlConfig>;

/// Maps a storage failure into the I/O error OpenRaft expects. OpenRaft
/// treats it as fatal, which closes admission (decision 2).
pub(crate) fn io_error(error: StorageError) -> io::Error {
    io::Error::other(error.kind().safe_message())
}

pub(crate) fn invalid(why: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

pub(crate) fn log_id_to_record(id: &LogId) -> ControlLogIdV1 {
    ControlLogIdV1 {
        term: id.leader_id.term,
        index: id.index,
    }
}

pub(crate) fn log_id_from_record(id: ControlLogIdV1) -> LogId {
    LogId::new(CommittedLeaderId::new(id.term), id.index)
}

pub(crate) fn vote_to_record(vote: &Vote) -> ControlVoteV1 {
    ControlVoteV1 {
        term: vote.leader_id.term,
        node_id: vote.leader_id.voted_for,
        committed: vote.committed,
    }
}

pub(crate) fn vote_from_record(vote: ControlVoteV1) -> Vote {
    if vote.committed {
        Vote::new_committed(vote.term, vote.node_id)
    } else {
        Vote::new(vote.term, vote.node_id)
    }
}

pub(crate) fn membership_to_record(membership: &Membership) -> io::Result<ControlMembershipV1> {
    ControlMembershipV1::new(
        membership.get_joint_config().clone(),
        membership
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect(),
    )
    .map_err(|_| invalid("control membership exceeds its bounds"))
}

pub(crate) fn membership_from_record(membership: &ControlMembershipV1) -> io::Result<Membership> {
    Membership::new(
        membership.configurations().to_vec(),
        membership
            .members()
            .iter()
            .map(|(id, node)| (*id, node.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
    .map_err(|_| invalid("control membership names an unknown voter"))
}

pub(crate) fn entry_to_record(entry: &Entry) -> io::Result<ControlLogEntryV1> {
    let payload = match &entry.payload {
        EntryPayload::Blank => ControlEntryPayloadV1::Blank,
        EntryPayload::Normal(ControlCommand::ClusterInit(init)) => {
            ControlEntryPayloadV1::ClusterInit(*init)
        }
        EntryPayload::Normal(ControlCommand::ReplicationPolicy(policy)) => {
            ControlEntryPayloadV1::ReplicationPolicy(*policy)
        }
        EntryPayload::Normal(ControlCommand::DesignatePrimary(designation)) => {
            ControlEntryPayloadV1::DesignatePrimary(*designation)
        }
        EntryPayload::Membership(membership) => {
            ControlEntryPayloadV1::Membership(membership_to_record(membership)?)
        }
    };
    Ok(ControlLogEntryV1 {
        log_id: log_id_to_record(&entry.log_id),
        payload,
    })
}

pub(crate) fn entry_from_record(record: &ControlLogEntryV1) -> io::Result<Entry> {
    let log_id = log_id_from_record(record.log_id);
    let payload = match &record.payload {
        ControlEntryPayloadV1::Blank => EntryPayload::Blank,
        ControlEntryPayloadV1::ClusterInit(init) => {
            EntryPayload::Normal(ControlCommand::ClusterInit(*init))
        }
        ControlEntryPayloadV1::ReplicationPolicy(policy) => {
            EntryPayload::Normal(ControlCommand::ReplicationPolicy(*policy))
        }
        ControlEntryPayloadV1::DesignatePrimary(designation) => {
            EntryPayload::Normal(ControlCommand::DesignatePrimary(*designation))
        }
        ControlEntryPayloadV1::Membership(membership) => {
            EntryPayload::Membership(membership_from_record(membership)?)
        }
    };
    Ok(Entry { log_id, payload })
}
