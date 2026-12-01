//! A joining node's start from its join file (ADR-0414 decisions 3 to 5):
//! step (a), finding this node in the file. The file is public data that
//! the cluster's `member add` wrote; it names this node's id and hold, never
//! authority, which is the member leaf's.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1,
    ControlNodeIdV1,
};
use riffdb_types::{ClusterJoinFileV1, MAX_CLUSTER_JOIN_FILE_BYTES_V1};

use crate::config::ControlPlaneJoinRefusal as Refusal;

/// What a join file names for this node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Join {
    /// The membership the node is started with.
    pub(crate) initial: ControlInitialMembershipV1,
    /// This node's id, which its control store is created with.
    pub(crate) node_id: ControlNodeIdV1,
    /// This node's registration hold.
    pub(crate) hold: [u8; 16],
    /// The member the file names as designated when it was written, which
    /// an empty directory first bootstraps from (ADR-0414 Amendment 1).
    pub(crate) designee: ControlNodeIdV1,
    /// The database id and history incarnation of the writer's store, which
    /// an empty directory's first bootstrap names (ADR-0414 Amendment 2).
    pub(crate) database_id: [u8; 16],
    pub(crate) history_incarnation: u64,
}

/// Reads the join file at `path` and finds the one member recorded at
/// `endpoint` with `tls_identity` (step (a)).
pub(crate) fn read(path: &Path, endpoint: &str, tls_identity: &str) -> Result<Join, Refusal> {
    use std::io::Read as _;
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| {
            file.take(MAX_CLUSTER_JOIN_FILE_BYTES_V1 as u64 + 1)
                .read_to_end(&mut bytes)
        })
        .map_err(|_| Refusal::JoinFileUnreadable)?;
    let file = ClusterJoinFileV1::decode(&bytes).map_err(|_| Refusal::JoinFileUnreadable)?;
    parse(&file, endpoint, tls_identity)
}

fn parse(file: &ClusterJoinFileV1, endpoint: &str, tls_identity: &str) -> Result<Join, Refusal> {
    let cluster_id = ControlClusterIdV1::new(file.cluster_id).ok_or(Refusal::JoinFileUnreadable)?;
    let mut voters = BTreeSet::new();
    let mut members = BTreeMap::new();
    for member in &file.members {
        let id = ControlNodeIdV1::new(member.node_id).ok_or(Refusal::JoinFileUnreadable)?;
        if member.voter {
            voters.insert(id);
        }
        members.insert(
            id,
            ControlMemberV1 {
                endpoint: member.endpoint.clone(),
                tls_identity: member.tls_identity.clone(),
                registration_hold: Some(member.registration_hold),
            },
        );
    }
    let mut mine = file
        .members
        .iter()
        .filter(|member| member.endpoint == endpoint && member.tls_identity == tls_identity);
    let (Some(me), None) = (mine.next(), mine.next()) else {
        return Err(Refusal::JoinFileWithoutThisNode);
    };
    let node_id = ControlNodeIdV1::new(me.node_id).ok_or(Refusal::JoinFileUnreadable)?;
    let designee =
        ControlNodeIdV1::new(file.designated_node_id).ok_or(Refusal::JoinFileUnreadable)?;
    let membership =
        ControlMembershipV1::new(vec![voters], members).map_err(|_| Refusal::JoinFileUnreadable)?;
    Ok(Join {
        initial: ControlInitialMembershipV1 {
            cluster_id,
            membership,
        },
        node_id,
        hold: me.registration_hold,
        designee,
        database_id: file.database_id,
        history_incarnation: file.history_incarnation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::ClusterJoinMemberV1;

    fn member(node_id: u64, voter: bool) -> ClusterJoinMemberV1 {
        ClusterJoinMemberV1 {
            node_id,
            endpoint: format!("https://192.0.2.{node_id}:7444"),
            tls_identity: format!("node-{node_id}.example.com"),
            registration_hold: [u8::try_from(node_id).unwrap(); 16],
            voter,
        }
    }

    // req: CPC-030
    #[test]
    fn a_joiner_finds_exactly_its_own_record_in_its_join_file() {
        let file = ClusterJoinFileV1::new(
            [9; 16],
            vec![member(4, true), member(7, false)],
            4,
            [5; 16],
            2,
        )
        .unwrap();
        let join = parse(&file, "https://192.0.2.7:7444", "node-7.example.com").unwrap();
        assert_eq!(join.node_id.get(), 7);
        assert_eq!(
            (join.database_id, join.history_incarnation),
            ([5; 16], 2),
            "the file names the writer's lineage"
        );
        assert_eq!(join.hold, [7; 16]);
        assert_eq!(join.designee.get(), 4, "the file names its designee");
        assert_eq!(join.initial.cluster_id.as_bytes(), &[9; 16]);
        assert_eq!(join.initial.membership.members().len(), 2);
        // Neither field alone finds the node.
        for (endpoint, identity) in [
            ("https://192.0.2.7:7444", "node-4.example.com"),
            ("https://192.0.2.4:7444", "node-7.example.com"),
        ] {
            assert_eq!(
                parse(&file, endpoint, identity),
                Err(Refusal::JoinFileWithoutThisNode)
            );
        }
        // Two records of this node are ambiguous.
        let mut twice = member(8, false);
        twice.endpoint = "https://192.0.2.7:7444".to_owned();
        twice.tls_identity = "node-7.example.com".to_owned();
        let file = ClusterJoinFileV1::new(
            [9; 16],
            vec![member(4, true), member(7, false), twice],
            4,
            [5; 16],
            2,
        )
        .unwrap();
        assert_eq!(
            parse(&file, "https://192.0.2.7:7444", "node-7.example.com"),
            Err(Refusal::JoinFileWithoutThisNode)
        );
        assert_eq!(
            read(
                Path::new("/nonexistent/riffdb-join.json"),
                "https://192.0.2.7:7444",
                "node-7.example.com"
            ),
            Err(Refusal::JoinFileUnreadable)
        );
    }
}
