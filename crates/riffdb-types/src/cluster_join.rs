//! The join file `riffdb.cluster-join/v1` (ADR-0414 decision 3): the
//! membership `riffdb cluster member add` or `cluster status` wrote, which a
//! joining node names as its `join_file`. Public data, never a secret or an
//! authority: a join is authorized only by `member add` and the member leaf.
//! It names the node designated when it was written (ADR-0414 Amendment 1),
//! which an empty directory first bootstraps from, and the database id and
//! history incarnation of the writer's store (ADR-0414 Amendment 2), which
//! that first bootstrap names.
use serde::{Deserialize, Serialize};

use crate::MAX_REPLICATION_VOTERS_V1;

/// The format tag of the join file.
pub const CLUSTER_JOIN_FORMAT_V1: &str = "riffdb.cluster-join/v1";
/// The largest join file accepted.
pub const MAX_CLUSTER_JOIN_FILE_BYTES_V1: usize = 64 * 1024;
/// The most member records a join file holds: the control store's member
/// limit.
pub const MAX_CLUSTER_JOIN_MEMBERS_V1: usize = 2 * MAX_REPLICATION_VOTERS_V1;

/// One member record of a join file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterJoinMemberV1 {
    /// Its nonzero node id.
    pub node_id: u64,
    /// Its cluster listener, an https URL.
    pub endpoint: String,
    /// The canonical DNS name or IP literal its member leaf is valid for.
    pub tls_identity: String,
    /// Its nonzero registration hold.
    pub registration_hold: [u8; 16],
    /// A voter of the current configuration; otherwise a learner.
    pub voter: bool,
}

/// A parsed join file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterJoinFileV1 {
    /// The cluster's nonzero id.
    pub cluster_id: [u8; 16],
    /// Every member, in node id order, each id once.
    pub members: Vec<ClusterJoinMemberV1>,
    /// The member designated when the file was written (ADR-0414
    /// Amendment 1): the source of an empty directory's first bootstrap.
    pub designated_node_id: u64,
    /// The database id the writer's store records (ADR-0414 Amendment 2).
    pub database_id: [u8; 16],
    /// The history incarnation the writer's store records (ADR-0414
    /// Amendment 2), nonzero.
    pub history_incarnation: u64,
}

/// Why a join file was refused. Names no value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterJoinFileError {
    /// Over 64 KiB or over the member limit.
    TooLarge,
    /// Not `riffdb.cluster-join/v1` JSON of the documented shape.
    Malformed,
}

impl std::fmt::Display for ClusterJoinFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooLarge => "the join file exceeds 64 KiB or the member limit",
            Self::Malformed => "the join file is not a riffdb.cluster-join/v1 document",
        })
    }
}

impl std::error::Error for ClusterJoinFileError {}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    format: String,
    cluster_id: String,
    designated_node_id: u64,
    database_id: String,
    history_incarnation: u64,
    members: Vec<Member>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    node_id: u64,
    endpoint: String,
    tls_identity: String,
    registration_hold: String,
    role: String,
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N
        || !text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut bytes = [0_u8; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(bytes)
}

impl ClusterJoinFileV1 {
    /// The checked file: a nonzero cluster id, 1 to the member limit
    /// records, each with a nonzero node id and hold, ids and holds unique,
    /// at least one voter, a designee that is one of the records, and a
    /// nonzero database id and history incarnation; records are put in node
    /// id order.
    ///
    /// # Errors
    ///
    /// The shape above does not hold.
    pub fn new(
        cluster_id: [u8; 16],
        mut members: Vec<ClusterJoinMemberV1>,
        designated_node_id: u64,
        database_id: [u8; 16],
        history_incarnation: u64,
    ) -> Result<Self, ClusterJoinFileError> {
        if members.len() > MAX_CLUSTER_JOIN_MEMBERS_V1 {
            return Err(ClusterJoinFileError::TooLarge);
        }
        members.sort_by_key(|member| member.node_id);
        let mut holds = members
            .iter()
            .map(|member| member.registration_hold)
            .collect::<Vec<_>>();
        holds.sort_unstable();
        if cluster_id == [0; 16]
            || database_id == [0; 16]
            || history_incarnation == 0
            || members.is_empty()
            || !members.iter().any(|member| member.voter)
            || members
                .iter()
                .any(|member| member.node_id == 0 || member.registration_hold == [0; 16])
            || members
                .windows(2)
                .any(|pair| pair[0].node_id == pair[1].node_id)
            || holds.windows(2).any(|pair| pair[0] == pair[1])
            || !members
                .iter()
                .any(|member| member.node_id == designated_node_id)
        {
            return Err(ClusterJoinFileError::Malformed);
        }
        Ok(Self {
            cluster_id,
            members,
            designated_node_id,
            database_id,
            history_incarnation,
        })
    }

    /// The canonical JSON document.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let document = Document {
            format: CLUSTER_JOIN_FORMAT_V1.to_owned(),
            cluster_id: hex(&self.cluster_id),
            designated_node_id: self.designated_node_id,
            database_id: hex(&self.database_id),
            history_incarnation: self.history_incarnation,
            members: self
                .members
                .iter()
                .map(|member| Member {
                    node_id: member.node_id,
                    endpoint: member.endpoint.clone(),
                    tls_identity: member.tls_identity.clone(),
                    registration_hold: hex(&member.registration_hold),
                    role: if member.voter { "voter" } else { "learner" }.to_owned(),
                })
                .collect(),
        };
        let mut bytes = serde_json::to_vec_pretty(&document).unwrap_or_default();
        bytes.push(b'\n');
        bytes
    }

    /// Parses a join file.
    ///
    /// # Errors
    ///
    /// It is over its bounds or not of the documented shape.
    pub fn decode(bytes: &[u8]) -> Result<Self, ClusterJoinFileError> {
        if bytes.len() > MAX_CLUSTER_JOIN_FILE_BYTES_V1 {
            return Err(ClusterJoinFileError::TooLarge);
        }
        let document: Document =
            serde_json::from_slice(bytes).map_err(|_| ClusterJoinFileError::Malformed)?;
        if document.format != CLUSTER_JOIN_FORMAT_V1 {
            return Err(ClusterJoinFileError::Malformed);
        }
        if document.members.len() > MAX_CLUSTER_JOIN_MEMBERS_V1 {
            return Err(ClusterJoinFileError::TooLarge);
        }
        let cluster_id = unhex(&document.cluster_id).ok_or(ClusterJoinFileError::Malformed)?;
        let members = document
            .members
            .into_iter()
            .map(|member| {
                Ok(ClusterJoinMemberV1 {
                    node_id: member.node_id,
                    endpoint: member.endpoint,
                    tls_identity: member.tls_identity,
                    registration_hold: unhex(&member.registration_hold)
                        .ok_or(ClusterJoinFileError::Malformed)?,
                    voter: match member.role.as_str() {
                        "voter" => true,
                        "learner" => false,
                        _ => return Err(ClusterJoinFileError::Malformed),
                    },
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let database_id = unhex(&document.database_id).ok_or(ClusterJoinFileError::Malformed)?;
        Self::new(
            cluster_id,
            members,
            document.designated_node_id,
            database_id,
            document.history_incarnation,
        )
    }

    /// The designated member's record.
    #[must_use]
    pub fn designee(&self) -> &ClusterJoinMemberV1 {
        self.members
            .iter()
            .find(|member| member.node_id == self.designated_node_id)
            .unwrap_or(&self.members[0])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(node_id: u64, hold: u8, voter: bool) -> ClusterJoinMemberV1 {
        ClusterJoinMemberV1 {
            node_id,
            endpoint: format!("https://node-{node_id}.example.com:7444"),
            tls_identity: format!("node-{node_id}.example.com"),
            registration_hold: [hold; 16],
            voter,
        }
    }

    // req: CPC-030
    #[test]
    fn a_join_file_round_trips_and_refuses_every_malformed_shape() {
        let file = ClusterJoinFileV1::new(
            [7; 16],
            vec![member(9, 2, false), member(3, 1, true)],
            3,
            [5; 16],
            4,
        )
        .unwrap();
        assert_eq!(file.members[0].node_id, 3, "records are in node id order");
        assert_eq!(file.designee().node_id, 3);
        let bytes = file.encode();
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains("\"format\": \"riffdb.cluster-join/v1\"")
        );
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains("\"designated_node_id\": 3")
        );
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains("\"history_incarnation\": 4")
        );
        assert_eq!(ClusterJoinFileV1::decode(&bytes).unwrap(), file);

        let malformed =
            |cluster, members| ClusterJoinFileV1::new(cluster, members, 1, [5; 16], 4).unwrap_err();
        assert_eq!(
            malformed([0; 16], vec![member(1, 1, true)]),
            ClusterJoinFileError::Malformed
        );
        assert_eq!(malformed([7; 16], vec![]), ClusterJoinFileError::Malformed);
        assert_eq!(
            malformed([7; 16], vec![member(1, 1, false)]),
            ClusterJoinFileError::Malformed
        );
        assert_eq!(
            malformed([7; 16], vec![member(0, 1, true)]),
            ClusterJoinFileError::Malformed
        );
        // ADR-0414 Amendment 1: the designee is one of the records.
        assert_eq!(
            ClusterJoinFileV1::new([7; 16], vec![member(1, 1, true)], 2, [5; 16], 4),
            Err(ClusterJoinFileError::Malformed)
        );
        assert_eq!(
            ClusterJoinFileV1::new([7; 16], vec![member(1, 1, true)], 0, [5; 16], 4),
            Err(ClusterJoinFileError::Malformed)
        );
        // ADR-0414 Amendment 2: a nonzero database id and incarnation.
        assert_eq!(
            ClusterJoinFileV1::new([7; 16], vec![member(1, 1, true)], 1, [0; 16], 4),
            Err(ClusterJoinFileError::Malformed)
        );
        assert_eq!(
            ClusterJoinFileV1::new([7; 16], vec![member(1, 1, true)], 1, [5; 16], 0),
            Err(ClusterJoinFileError::Malformed)
        );
        assert_eq!(
            malformed([7; 16], vec![member(1, 0, true)]),
            ClusterJoinFileError::Malformed
        );
        assert_eq!(
            malformed([7; 16], vec![member(1, 1, true), member(1, 2, false)]),
            ClusterJoinFileError::Malformed
        );
        assert_eq!(
            malformed([7; 16], vec![member(1, 1, true), member(2, 1, false)]),
            ClusterJoinFileError::Malformed
        );
        assert_eq!(
            malformed(
                [7; 16],
                (1..=31).map(|id| member(id, id as u8, true)).collect()
            ),
            ClusterJoinFileError::TooLarge
        );

        let text = String::from_utf8(bytes).unwrap();
        for wrong in [
            text.replace("cluster-join/v1", "cluster-join/v2"),
            text.replace("\"voter\"", "\"observer\""),
            text.replace("\"cluster_id\"", "\"cluster\""),
            text.replace("07070707", "0707070G"),
            text.replace("\"designated_node_id\": 3", "\"designated_node_id\": 4"),
            text.replace("  \"designated_node_id\": 3,\n", ""),
            text.replace("  \"history_incarnation\": 4,\n", ""),
            text.replace("\"history_incarnation\": 4", "\"history_incarnation\": 0"),
            text.replace("05050505", "0505050G"),
            "{}".to_owned(),
        ] {
            assert_eq!(
                ClusterJoinFileV1::decode(wrong.as_bytes()),
                Err(ClusterJoinFileError::Malformed),
                "{wrong}"
            );
        }
        assert_eq!(
            ClusterJoinFileV1::decode(&vec![b' '; MAX_CLUSTER_JOIN_FILE_BYTES_V1 + 1]),
            Err(ClusterJoinFileError::TooLarge)
        );
    }
}
