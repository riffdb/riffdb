//! The control-plane RPC methods of `control_rpc_v1.proto` and their bounds
//! (ADR-0387 decisions 2, 6b and 8).
//!
//! The service is routed by hand on the administrative replication listener,
//! so this table is the one place that names each method's path and bounds
//! its request and response sizes.

/// The gRPC service the control RPCs are methods of.
pub const CONTROL_PLANE_SERVICE_V1: &str = "riffdb.control.v1.ControlPlaneService";

/// Entries one append request may carry.
pub const MAX_CONTROL_APPEND_ENTRIES_V1: usize = 64;

/// Encoded bytes of one closed control record (the store's record bound).
pub const MAX_CONTROL_RPC_RECORD_BYTES_V1: usize = 64 * 1024;

/// Encoded bytes of every control request but append and snapshot, and of
/// every control response.
pub const MAX_CONTROL_SMALL_MESSAGE_BYTES_V1: usize = 1024;

/// Encoded bytes of one append request: its entries plus framing.
pub const MAX_CONTROL_APPEND_REQUEST_BYTES_V1: usize = MAX_CONTROL_APPEND_ENTRIES_V1
    * MAX_CONTROL_RPC_RECORD_BYTES_V1
    + MAX_CONTROL_SMALL_MESSAGE_BYTES_V1;

/// Encoded bytes of one snapshot request: the bounded snapshot plus framing.
pub const MAX_CONTROL_SNAPSHOT_REQUEST_BYTES_V1: usize =
    MAX_CONTROL_RPC_RECORD_BYTES_V1 + MAX_CONTROL_SMALL_MESSAGE_BYTES_V1;

/// One control RPC method.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ControlRpcMethodV1 {
    /// `Append`: log replication and heartbeat.
    Append,
    /// `Vote`.
    Vote,
    /// `PreVote`.
    PreVote,
    /// `InstallSnapshot`.
    InstallSnapshot,
    /// `TransferLeader`.
    TransferLeader,
    /// `FrontierReport`.
    FrontierReport,
    /// `RollbackCheck` (ADR-0387 Amendment 10).
    RollbackCheck,
}

impl ControlRpcMethodV1 {
    /// Every method.
    pub const ALL: [Self; 7] = [
        Self::Append,
        Self::Vote,
        Self::PreVote,
        Self::InstallSnapshot,
        Self::TransferLeader,
        Self::FrontierReport,
        Self::RollbackCheck,
    ];

    /// The full gRPC path.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::Append => "/riffdb.control.v1.ControlPlaneService/Append",
            Self::Vote => "/riffdb.control.v1.ControlPlaneService/Vote",
            Self::PreVote => "/riffdb.control.v1.ControlPlaneService/PreVote",
            Self::InstallSnapshot => "/riffdb.control.v1.ControlPlaneService/InstallSnapshot",
            Self::TransferLeader => "/riffdb.control.v1.ControlPlaneService/TransferLeader",
            Self::FrontierReport => "/riffdb.control.v1.ControlPlaneService/FrontierReport",
            Self::RollbackCheck => "/riffdb.control.v1.ControlPlaneService/RollbackCheck",
        }
    }

    /// The method a gRPC path names, if any.
    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|method| method.path() == path)
    }

    /// The largest encoded request this method accepts.
    #[must_use]
    pub const fn max_request_bytes(self) -> usize {
        match self {
            Self::Append => MAX_CONTROL_APPEND_REQUEST_BYTES_V1,
            Self::InstallSnapshot => MAX_CONTROL_SNAPSHOT_REQUEST_BYTES_V1,
            Self::Vote
            | Self::PreVote
            | Self::TransferLeader
            | Self::FrontierReport
            | Self::RollbackCheck => MAX_CONTROL_SMALL_MESSAGE_BYTES_V1,
        }
    }

    /// The largest encoded response this method returns.
    #[must_use]
    pub const fn max_response_bytes(self) -> usize {
        MAX_CONTROL_SMALL_MESSAGE_BYTES_V1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_path_names_its_own_method_of_the_service() {
        for method in ControlRpcMethodV1::ALL {
            assert_eq!(ControlRpcMethodV1::from_path(method.path()), Some(method));
            assert!(
                method
                    .path()
                    .starts_with(&format!("/{CONTROL_PLANE_SERVICE_V1}/"))
            );
        }
        assert_eq!(
            ControlRpcMethodV1::from_path("/riffdb.control.v1.ControlPlaneService/Other"),
            None
        );
    }
}
