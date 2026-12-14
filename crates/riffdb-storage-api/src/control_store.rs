//! Node-local control store of the ADR-0387 control plane.
//!
//! Decision 3 fixes the closed set of control log entries; decision 11 puts
//! them, the vote and the applied control state in `<database>.control.redb`,
//! a store of its own: never journaled, written by the commit coordinator,
//! backed up or archived. Every type here is a RiffDB type. Terms, indexes and
//! node ids are plain integers, so no record, key or port names a consensus
//! library type (CPC-001).
//!
//! The applied control state is a bounded value: one membership, the cluster
//! initialisation, the latest policy and the latest designation. Applying a
//! designation takes its epoch from its own log id and refuses a second
//! designation in one term (decision 4, CPC-002).

mod codec;
mod reports_digest;
mod state_machine;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use riffdb_types::{DatabaseId, LeadershipEpochV1, MAX_REPLICATION_VOTERS_V1};

use crate::error::StorageError;

pub use codec::{
    CONTROL_RECORD_VERSION_V1, ControlCodecError, decode_control_identity,
    decode_control_initial_membership, decode_control_log_entry, decode_control_log_id,
    decode_control_peer_high_water, decode_control_rollback_counter, decode_control_snapshot,
    decode_control_state_machine, decode_control_vote, encode_control_identity,
    encode_control_initial_membership, encode_control_log_entry, encode_control_log_id,
    encode_control_peer_high_water, encode_control_rollback_counter, encode_control_snapshot,
    encode_control_state_machine, encode_control_vote,
};
pub use reports_digest::{ControlReportDigestInputV1, control_reports_digest_v1};
pub use state_machine::{ControlApplyOutcomeV1, ControlRefusalV1};

/// Members (voters and learners) one membership may name.
pub const MAX_CONTROL_MEMBERS_V1: usize = 2 * MAX_REPLICATION_VOTERS_V1;
/// Configurations one membership may hold: one, or two while joint.
pub const MAX_CONTROL_CONFIGURATIONS_V1: usize = 2;
/// Bytes of one member endpoint.
pub const MAX_CONTROL_ENDPOINT_BYTES_V1: usize = 256;
/// Bytes of one member TLS identity.
pub const MAX_CONTROL_TLS_IDENTITY_BYTES_V1: usize = 512;
/// Bytes of one snapshot id.
pub const MAX_CONTROL_SNAPSHOT_ID_BYTES_V1: usize = 128;
/// Bytes of one encoded control record, including its version byte.
pub const MAX_CONTROL_RECORD_BYTES_V1: usize = 64 * 1024;
/// Log entries the store retains between purges. Snapshots purge the log
/// long before this bound; reaching it refuses the append.
pub const MAX_CONTROL_RETAINED_ENTRIES_V1: u64 = 4096;
/// Entries one append or one read may carry.
pub const MAX_CONTROL_BATCH_ENTRIES_V1: usize = 1024;

/// Random, nonzero node id fixed when a control store is created.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ControlNodeIdV1(NonZeroU64);

impl ControlNodeIdV1 {
    /// Zero is unassigned.
    #[must_use]
    pub const fn new(value: u64) -> Option<Self> {
        match NonZeroU64::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// The integer the store and the control records carry.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl std::fmt::Display for ControlNodeIdV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0.get())
    }
}

/// Sixty-four bits of entropy the creator of a control store supplies for its
/// node id. The storage crates hold no entropy source (ADR-0018 fixes the
/// direct `getrandom` owners); the production caller samples one, and a store
/// refuses a value that is not a valid node id.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlNodeEntropyV1([u8; 8]);

impl ControlNodeEntropyV1 {
    /// Wraps sampled bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 8]) -> Self {
        Self(bytes)
    }

    /// The node id these bytes denote; all-zero bytes denote none.
    #[must_use]
    pub const fn node_id(self) -> Option<ControlNodeIdV1> {
        ControlNodeIdV1::new(u64::from_le_bytes(self.0))
    }
}

/// Random, nonzero cluster id, checked on every control RPC (decision 11).
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ControlClusterIdV1([u8; 16]);

impl ControlClusterIdV1 {
    /// All-zero bytes are unassigned.
    #[must_use]
    pub fn new(bytes: [u8; 16]) -> Option<Self> {
        (bytes != [0; 16]).then_some(Self(bytes))
    }

    /// Canonical bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl std::fmt::Debug for ControlClusterIdV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ControlClusterIdV1([redacted])")
    }
}

/// The identity a control store is created with and never changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlStoreIdentityV1 {
    /// This node's id.
    pub node_id: ControlNodeIdV1,
    /// The cluster this node belongs to.
    pub cluster_id: ControlClusterIdV1,
}

/// Position of one control log entry: the term that appended it and its index.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ControlLogIdV1 {
    /// Term of the leader that appended the entry.
    pub term: u64,
    /// Consecutive log index.
    pub index: u64,
}

/// The persisted vote: in one term a node votes for at most one candidate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlVoteV1 {
    /// Term of the vote.
    pub term: u64,
    /// The candidate voted for.
    pub node_id: ControlNodeIdV1,
    /// Whether a quorum granted this vote.
    pub committed: bool,
}

/// Acknowledgement mode of the replication policy (annex 4.8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlAcknowledgementModeV1 {
    /// Release after local durability.
    Local,
    /// Release after K voters acknowledge.
    Quorum,
}

/// Replication policy: mode, K and `auto_failover`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlReplicationPolicyV1 {
    /// Acknowledgement mode.
    pub mode: ControlAcknowledgementModeV1,
    /// K, the acknowledgement count.
    pub acknowledgement_count: u32,
    /// Whether automatic failover is permitted.
    pub auto_failover: bool,
}

/// Cluster initialisation entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlClusterInitV1 {
    /// The database this control plane governs.
    pub database_id: DatabaseId,
    /// The cluster id.
    pub cluster_id: ControlClusterIdV1,
    /// The store's leadership epoch at initialisation; a designation's epoch
    /// is this base plus the term of its own log id.
    pub epoch_base: u64,
    /// Initial policy.
    pub policy: ControlReplicationPolicyV1,
}

/// Role of one member record.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ControlMemberRoleV1 {
    /// Named in at least one voter configuration.
    Voter,
    /// Receives the log without voting.
    Learner,
}

/// One member: endpoint, TLS identity, registration hold and role.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ControlMemberV1 {
    /// Administrative replication endpoint.
    pub endpoint: String,
    /// Verified TLS identity the member authenticates as.
    pub tls_identity: String,
    /// The primary's registration hold for this member, once ensured.
    pub registration_hold: Option<[u8; 16]>,
}

/// Membership: one or two voter configurations and every member record.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ControlMembershipV1 {
    configurations: Vec<BTreeSet<ControlNodeIdV1>>,
    members: BTreeMap<ControlNodeIdV1, ControlMemberV1>,
}

impl ControlMembershipV1 {
    /// Validates bounds and that every voter has a member record.
    pub fn new(
        configurations: Vec<BTreeSet<ControlNodeIdV1>>,
        members: BTreeMap<ControlNodeIdV1, ControlMemberV1>,
    ) -> Result<Self, ControlCodecError> {
        if configurations.len() > MAX_CONTROL_CONFIGURATIONS_V1
            || members.len() > MAX_CONTROL_MEMBERS_V1
            || configurations
                .iter()
                .any(|config| config.is_empty() || config.len() > MAX_REPLICATION_VOTERS_V1)
            || configurations
                .iter()
                .flatten()
                .any(|voter| !members.contains_key(voter))
            || members.values().any(|member| {
                member.endpoint.len() > MAX_CONTROL_ENDPOINT_BYTES_V1
                    || member.tls_identity.len() > MAX_CONTROL_TLS_IDENTITY_BYTES_V1
            })
        {
            return Err(ControlCodecError::Invalid);
        }
        Ok(Self {
            configurations,
            members,
        })
    }

    /// The voter configurations, two while joint.
    #[must_use]
    pub fn configurations(&self) -> &[BTreeSet<ControlNodeIdV1>] {
        &self.configurations
    }

    /// Every member record.
    #[must_use]
    pub const fn members(&self) -> &BTreeMap<ControlNodeIdV1, ControlMemberV1> {
        &self.members
    }

    /// The role a member holds: voter when named in any configuration.
    #[must_use]
    pub fn role(&self, node: ControlNodeIdV1) -> Option<ControlMemberRoleV1> {
        self.members.get(&node)?;
        Some(
            if self
                .configurations
                .iter()
                .any(|config| config.contains(&node))
            {
                ControlMemberRoleV1::Voter
            } else {
                ControlMemberRoleV1::Learner
            },
        )
    }
}

/// The initial membership a joining node is started with (ADR-0393 decision
/// 5): the `member add` output, its cluster id and every member's node id,
/// endpoint and identity. A local record, never in the log; it exists from
/// the join step until the node first applies a membership that records it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlInitialMembershipV1 {
    /// The cluster the node joins.
    pub cluster_id: ControlClusterIdV1,
    /// The membership current when the node was added, recording the node.
    pub membership: ControlMembershipV1,
}

/// What a new control store holds from its first transaction (ADR-0414
/// decision 4(c) and 5): a store never becomes visible without its identity
/// and either the cluster's seed or the joiner's initial membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlStoreGenesisV1 {
    /// `cluster init`'s own single-voter entries, committed, with the vote
    /// that names this node.
    Seed {
        /// The seed entries, from index 0.
        entries: Vec<ControlLogEntryV1>,
        /// The last seed entry, committed.
        committed: ControlLogIdV1,
        /// The node's own vote.
        vote: ControlVoteV1,
    },
    /// A joiner's initial membership, from its join file.
    Initial(ControlInitialMembershipV1),
}

/// `Fork` mints a new incarnation; `Continue` keeps it (decision 4).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlDesignationKindV1 {
    /// New history incarnation through the ADR-0072 stamp path.
    Fork,
    /// Incarnation kept.
    Continue,
}

/// The designee's durable head when it designates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlDesignationAnchorV1 {
    /// Epoch of the head frame.
    pub leadership_epoch: u64,
    /// Transaction sequence of the head frame.
    pub transaction_sequence: u64,
    /// History incarnation of the head frame.
    pub history_incarnation: u64,
    /// History hash of the head frame.
    pub history_hash: [u8; 32],
}

/// Primary designation entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlDesignatePrimaryV1 {
    /// The designee.
    pub node_id: ControlNodeIdV1,
    /// Epoch base plus the term of this entry's own log id.
    pub epoch: LeadershipEpochV1,
    /// `Fork` or `Continue`.
    pub kind: ControlDesignationKindV1,
    /// The designee's head.
    pub anchor: ControlDesignationAnchorV1,
    /// The policy governing this epoch.
    pub policy: ControlReplicationPolicyV1,
    /// Digest of every frontier report used.
    pub reports_digest: [u8; 32],
    /// Whether the designation accepted loss.
    pub accepted_loss: bool,
}

/// The most designations the applied control state retains (annex 4.2 and
/// 4.8). A frontier report, or an automatic `Fork`, that needs a designation
/// older than the oldest retained one fails closed.
pub const MAX_DESIGNATION_CHAIN_V1: usize = 64;

/// One applied designation retained in the bounded designation chain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlDesignationLinkV1 {
    /// The designee.
    pub node_id: ControlNodeIdV1,
    /// The designation's epoch.
    pub epoch: LeadershipEpochV1,
    /// `Fork` or `Continue`.
    pub kind: ControlDesignationKindV1,
    /// The designee's head when the designation was appended.
    pub anchor: ControlDesignationAnchorV1,
    /// The policy that governs the epoch.
    pub policy: ControlReplicationPolicyV1,
}

impl ControlDesignationLinkV1 {
    /// The link a designation leaves in the chain.
    #[must_use]
    pub const fn of(designation: &ControlDesignatePrimaryV1) -> Self {
        Self {
            node_id: designation.node_id,
            epoch: designation.epoch,
            kind: designation.kind,
            anchor: designation.anchor,
            policy: designation.policy,
        }
    }
}

/// The closed control entry set of ADR-0387 decision 3.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlEntryPayloadV1 {
    /// Library blank entry opening a term.
    Blank,
    /// Cluster initialisation.
    ClusterInit(ControlClusterInitV1),
    /// Replication policy change.
    ReplicationPolicy(ControlReplicationPolicyV1),
    /// Membership configuration.
    Membership(ControlMembershipV1),
    /// Primary designation.
    DesignatePrimary(ControlDesignatePrimaryV1),
}

/// One control log entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlLogEntryV1 {
    /// Its position.
    pub log_id: ControlLogIdV1,
    /// Its payload.
    pub payload: ControlEntryPayloadV1,
}

/// Bounds of the retained log.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ControlLogStateV1 {
    /// Last entry purged into a snapshot.
    pub last_purged: Option<ControlLogIdV1>,
    /// Last entry present, or the last purged when none is.
    pub last: Option<ControlLogIdV1>,
}

/// The bounded applied control state.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ControlStateMachineV1 {
    /// Last applied entry.
    pub last_applied: Option<ControlLogIdV1>,
    /// Entry of the applied membership.
    pub membership_log_id: Option<ControlLogIdV1>,
    /// The applied membership.
    pub membership: ControlMembershipV1,
    /// Cluster initialisation, once applied.
    pub cluster_init: Option<ControlClusterInitV1>,
    /// Latest policy.
    pub policy: Option<ControlReplicationPolicyV1>,
    /// Entry of the latest designation.
    pub designation_log_id: Option<ControlLogIdV1>,
    /// Latest designation.
    pub designation: Option<ControlDesignatePrimaryV1>,
    /// Entries applied as refusals.
    pub refused_entries: u64,
    /// The newest applied designations in epoch order, the latest last, at
    /// most [`MAX_DESIGNATION_CHAIN_V1`].
    pub designation_chain: Vec<ControlDesignationLinkV1>,
}

/// A snapshot of the applied control state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlSnapshotV1 {
    /// Last entry the snapshot covers.
    pub last_log_id: Option<ControlLogIdV1>,
    /// Bounded snapshot id.
    pub snapshot_id: String,
    /// The applied state at `last_log_id`.
    pub state: ControlStateMachineV1,
}

/// Per-member high-water mark observed by a voter (ADR-0387 Amendment 10).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ControlPeerHighWaterV1 {
    /// Highest monotonic control-store rollback counter observed from this member.
    pub rollback_counter: u64,
    /// Highest persisted vote term observed from this member.
    pub voted_term: u64,
    /// Leadership epoch of the highest changelog frame acknowledged by this member.
    pub acked_epoch: u64,
    /// Sequence of the highest changelog frame acknowledged by this member.
    pub acked_sequence: u64,
}

impl ControlPeerHighWaterV1 {
    /// Merges `other` component-wise (and lexicographically for `(acked_epoch,
    /// acked_sequence)`). Returns `true` if any field strictly increased.
    pub fn merge_from(&mut self, other: Self) -> bool {
        let mut changed = false;
        if other.rollback_counter > self.rollback_counter {
            self.rollback_counter = other.rollback_counter;
            changed = true;
        }
        if other.voted_term > self.voted_term {
            self.voted_term = other.voted_term;
            changed = true;
        }
        if (other.acked_epoch, other.acked_sequence) > (self.acked_epoch, self.acked_sequence) {
            self.acked_epoch = other.acked_epoch;
            self.acked_sequence = other.acked_sequence;
            changed = true;
        }
        changed
    }

    /// Whether all fields are zero.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.rollback_counter == 0
            && self.voted_term == 0
            && self.acked_epoch == 0
            && self.acked_sequence == 0
    }
}

/// Same-disk rollback counter stored beside maintenance receipts outside the
/// database data directory (`<backup_root>/.maintenance/control-rollback.v1`,
/// ADR-0387 Amendment 10 item 1).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRollbackMarkerV1 {
    /// Member and cluster identity this marker belongs to.
    pub identity: ControlStoreIdentityV1,
    /// Monotonic control-store rollback counter.
    pub counter: u64,
    /// Highest acknowledged leadership epoch flushed to this marker.
    pub max_acked_epoch: u64,
    /// Highest acknowledged transaction sequence flushed to this marker.
    pub max_acked_sequence: u64,
}

/// Durable quarantine marker written once a member detects an out-of-band
/// rollback (`<backup_root>/.maintenance/control-rollback-quarantine.v1`,
/// ADR-0387 Amendment 10 items 1 and 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRollbackQuarantineV1 {
    /// Member and cluster identity that was detected as rolled back.
    pub identity: ControlStoreIdentityV1,
    /// Highest rollback counter observed from peers or local maintenance state.
    pub observed_counter: u64,
    /// Highest vote term observed from peers.
    pub observed_voted_term: u64,
    /// Highest acknowledged epoch observed from peers or local maintenance state.
    pub observed_acked_epoch: u64,
    /// Highest acknowledged sequence observed from peers or local maintenance state.
    pub observed_acked_sequence: u64,
}

/// Node-local persistence of one database's control plane.
///
/// Every mutating method is durable before it returns (decision 11: immediate
/// durability for every vote, append, purge and snapshot). The store is held
/// under the exclusive maintenance owner, is never written by the commit
/// coordinator, and is never part of a backup or archive.
pub trait ControlStorePort: Send + Sync + 'static {
    /// The identity minted when the store was created.
    fn identity(&self) -> ControlStoreIdentityV1;
    /// Reads the persisted vote.
    fn read_vote(&self) -> Result<Option<ControlVoteV1>, StorageError>;
    /// Persists the vote durably.
    fn save_vote(&self, vote: &ControlVoteV1) -> Result<(), StorageError>;
    /// Reads the retained log bounds.
    fn log_state(&self) -> Result<ControlLogStateV1, StorageError>;
    /// Reads at most [`MAX_CONTROL_BATCH_ENTRIES_V1`] entries in
    /// `start..end`, in index order.
    fn read_entries(&self, start: u64, end: u64) -> Result<Vec<ControlLogEntryV1>, StorageError>;
    /// Appends consecutive entries durably. The first must start immediately
    /// after the last retained entry, after the last purged one when none is
    /// retained, or at index 0 in an empty, never purged log; an overlap or a
    /// gap is refused, so the log never has a hole or a stale tail.
    fn append(&self, entries: &[ControlLogEntryV1]) -> Result<(), StorageError>;
    /// Removes every entry after `last_kept` durably.
    fn truncate_after(&self, last_kept: Option<ControlLogIdV1>) -> Result<(), StorageError>;
    /// Removes every entry up to and including `through` durably.
    fn purge_through(&self, through: ControlLogIdV1) -> Result<(), StorageError>;
    /// Persists the committed position durably.
    fn save_committed(&self, committed: Option<ControlLogIdV1>) -> Result<(), StorageError>;
    /// Reads the committed position.
    fn read_committed(&self) -> Result<Option<ControlLogIdV1>, StorageError>;
    /// Reads the applied control state.
    fn read_state_machine(&self) -> Result<ControlStateMachineV1, StorageError>;
    /// Persists the applied control state durably. When `state` applies a
    /// membership that records this node, the same transaction deletes the
    /// stored initial membership (ADR-0393 decision 5).
    fn save_state_machine(&self, state: &ControlStateMachineV1) -> Result<(), StorageError>;
    /// Reads the current snapshot.
    fn read_snapshot(&self) -> Result<Option<ControlSnapshotV1>, StorageError>;
    /// Persists a built snapshot durably.
    fn save_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError>;
    /// Installs a received snapshot: the snapshot and its state replace the
    /// applied state in one durable transaction, which also deletes the stored
    /// initial membership when that state's membership records this node.
    fn install_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError>;
    /// Reads the stored initial membership: present only from the join step
    /// until the node first applies a membership that records it.
    fn read_initial_membership(&self) -> Result<Option<ControlInitialMembershipV1>, StorageError>;
    /// Stores `initial` durably, replacing any stored one, and returns
    /// `true`; returns `false`, storing nothing, once the applied membership
    /// records this node, so a deleted record never returns. Refused unless
    /// `initial` names this store's cluster and records this store's node.
    fn save_initial_membership(
        &self,
        initial: &ControlInitialMembershipV1,
    ) -> Result<bool, StorageError>;
    /// Reads this control store's monotonic rollback counter (ADR-0387
    /// Amendment 10 item 1). Returns `0` only for a pre-Amendment-10 store that
    /// has not yet persisted a counter.
    fn read_rollback_counter(&self) -> Result<u64, StorageError>;
    /// Reads the bounded peer high-water marks stored in this control store
    /// (ADR-0387 Amendment 10 item 2).
    fn read_peer_high_water(
        &self,
    ) -> Result<BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>, StorageError>;
    /// Monotonically merges `updates` into the stored peer high-water map.
    /// Commits durably only when at least one entry strictly advances, and
    /// returns whether any entry advanced.
    fn merge_peer_high_water(
        &self,
        updates: &BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
    ) -> Result<bool, StorageError>;
    /// Removes stored peer high-water entries whose node id is not in `keep`.
    fn prune_peer_high_water(&self, keep: &BTreeSet<ControlNodeIdV1>) -> Result<(), StorageError>;
}
