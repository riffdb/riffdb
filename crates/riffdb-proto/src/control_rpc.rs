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

/// Full gRPC path of the additive transport-level `AppendBatch` coalescing RPC (`ADR-0444`).
pub const CONTROL_APPEND_BATCH_PATH_V1: &str = "/riffdb.control.v1.ControlPlaneService/AppendBatch";

/// Maximum per-database `Append` entries carried in one `AppendBatch` RPC (`ADR-0444` Decision 3).
pub const MAX_CONTROL_APPEND_BATCH_ITEMS_V1: usize = 64;

/// Maximum encoded bytes of one `AppendBatch` request or response (`ADR-0444` Decision 3).
pub const MAX_CONTROL_APPEND_BATCH_BYTES_V1: usize = 512 * 1024;

const CONTROL_APPEND_BATCH_MAGIC_V1: [u8; 4] = *b"RDBB";
const CONTROL_APPEND_BATCH_VERSION_V1: u8 = 1;
const CONTROL_APPEND_BATCH_KIND_REQUEST_V1: u8 = 1;
const CONTROL_APPEND_BATCH_KIND_RESPONSE_V1: u8 = 2;
const CONTROL_APPEND_BATCH_HEADER_BYTES_V1: usize = 8;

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

/// Every control-plane gRPC route served on the cluster listener: the seven
/// per-database unary methods plus the additive transport-level `AppendBatch`
/// coalescing route (`ADR-0444` Decision 3).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ControlRpcRouteV1 {
    /// One per-database unary control-plane RPC.
    Single(ControlRpcMethodV1),
    /// Multi-database transport-level `Append` heartbeat/log batch.
    AppendBatch,
}

impl ControlRpcRouteV1 {
    /// The full gRPC path of this route.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::Single(method) => method.path(),
            Self::AppendBatch => CONTROL_APPEND_BATCH_PATH_V1,
        }
    }

    /// Resolves a gRPC path on `riffdb.control.v1.ControlPlaneService`, if any.
    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        if path == CONTROL_APPEND_BATCH_PATH_V1 {
            return Some(Self::AppendBatch);
        }
        ControlRpcMethodV1::from_path(path).map(Self::Single)
    }

    /// Maximum encoded request bytes accepted by this route.
    #[must_use]
    pub const fn max_request_bytes(self) -> usize {
        match self {
            Self::Single(method) => method.max_request_bytes(),
            Self::AppendBatch => MAX_CONTROL_APPEND_BATCH_BYTES_V1,
        }
    }

    /// Maximum encoded response bytes returned by this route.
    #[must_use]
    pub const fn max_response_bytes(self) -> usize {
        match self {
            Self::Single(method) => method.max_response_bytes(),
            Self::AppendBatch => MAX_CONTROL_APPEND_BATCH_BYTES_V1,
        }
    }
}

/// Typed codec refusal for canonical `AppendBatch` wire frames (`ADR-0444`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlAppendBatchCodecError {
    /// A batch frame must contain at least one item.
    Empty,
    /// Item count exceeded [`MAX_CONTROL_APPEND_BATCH_ITEMS_V1`].
    TooManyItems,
    /// Encoded batch or item payload exceeded its strict byte ceiling.
    PayloadTooLarge,
    /// An item named a malformed [`riffdb_types::DatabaseAlias`].
    InvalidDatabaseAlias,
    /// Frame header, status discriminant, length prefix, or trailing bytes were invalid.
    Malformed,
}

impl std::fmt::Display for ControlAppendBatchCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Empty => "append batch must contain at least one entry",
            Self::TooManyItems => "append batch exceeds maximum item count",
            Self::PayloadTooLarge => "append batch exceeds maximum byte bound",
            Self::InvalidDatabaseAlias => "append batch entry contains invalid database alias",
            Self::Malformed => "append batch wire frame is malformed",
        })
    }
}

impl std::error::Error for ControlAppendBatchCodecError {}

/// One database's encoded `Append` request inside an `AppendBatch` frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlAppendBatchItemV1 {
    /// Target database alias.
    pub database: riffdb_types::DatabaseAlias,
    /// Canonical encoded `ControlAppendRequestV1` payload bytes.
    pub payload: Vec<u8>,
}

/// Bounded canonical transport batch of per-database `Append` requests (`ADR-0444` Decision 3).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlAppendBatchRequestV1 {
    /// Ordered `Append` entries (`1..=64`).
    pub items: Vec<ControlAppendBatchItemV1>,
}

impl ControlAppendBatchRequestV1 {
    /// Encodes this batch into its canonical wire representation.
    pub fn encode(&self) -> Result<Vec<u8>, ControlAppendBatchCodecError> {
        if self.items.is_empty() {
            return Err(ControlAppendBatchCodecError::Empty);
        }
        if self.items.len() > MAX_CONTROL_APPEND_BATCH_ITEMS_V1 {
            return Err(ControlAppendBatchCodecError::TooManyItems);
        }
        let mut total = CONTROL_APPEND_BATCH_HEADER_BYTES_V1;
        for item in &self.items {
            let db_bytes = item.database.as_str().as_bytes();
            if item.payload.is_empty() || item.payload.len() > MAX_CONTROL_APPEND_REQUEST_BYTES_V1 {
                return Err(ControlAppendBatchCodecError::PayloadTooLarge);
            }
            let entry_len = 2usize
                .checked_add(db_bytes.len())
                .and_then(|v| v.checked_add(4))
                .and_then(|v| v.checked_add(item.payload.len()))
                .ok_or(ControlAppendBatchCodecError::PayloadTooLarge)?;
            total = total
                .checked_add(entry_len)
                .ok_or(ControlAppendBatchCodecError::PayloadTooLarge)?;
            if total > MAX_CONTROL_APPEND_BATCH_BYTES_V1 {
                return Err(ControlAppendBatchCodecError::PayloadTooLarge);
            }
        }
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&CONTROL_APPEND_BATCH_MAGIC_V1);
        out.push(CONTROL_APPEND_BATCH_VERSION_V1);
        out.push(CONTROL_APPEND_BATCH_KIND_REQUEST_V1);
        let count = u16::try_from(self.items.len())
            .map_err(|_| ControlAppendBatchCodecError::TooManyItems)?;
        out.extend_from_slice(&count.to_le_bytes());
        for item in &self.items {
            let db_bytes = item.database.as_str().as_bytes();
            let db_len = u16::try_from(db_bytes.len())
                .map_err(|_| ControlAppendBatchCodecError::InvalidDatabaseAlias)?;
            let payload_len = u32::try_from(item.payload.len())
                .map_err(|_| ControlAppendBatchCodecError::PayloadTooLarge)?;
            out.extend_from_slice(&db_len.to_le_bytes());
            out.extend_from_slice(db_bytes);
            out.extend_from_slice(&payload_len.to_le_bytes());
            out.extend_from_slice(&item.payload);
        }
        Ok(out)
    }

    /// Strictly decodes a canonical `AppendBatch` request frame.
    pub fn decode(bytes: &[u8]) -> Result<Self, ControlAppendBatchCodecError> {
        if bytes.len() > MAX_CONTROL_APPEND_BATCH_BYTES_V1 {
            return Err(ControlAppendBatchCodecError::PayloadTooLarge);
        }
        if bytes.len() < CONTROL_APPEND_BATCH_HEADER_BYTES_V1 {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        if bytes[0..4] != CONTROL_APPEND_BATCH_MAGIC_V1
            || bytes[4] != CONTROL_APPEND_BATCH_VERSION_V1
            || bytes[5] != CONTROL_APPEND_BATCH_KIND_REQUEST_V1
        {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        let count = usize::from(u16::from_le_bytes([bytes[6], bytes[7]]));
        if count == 0 {
            return Err(ControlAppendBatchCodecError::Empty);
        }
        if count > MAX_CONTROL_APPEND_BATCH_ITEMS_V1 {
            return Err(ControlAppendBatchCodecError::TooManyItems);
        }
        let mut cursor = CONTROL_APPEND_BATCH_HEADER_BYTES_V1;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let db_len_bytes = bytes
                .get(cursor..cursor + 2)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            cursor += 2;
            let db_len = usize::from(u16::from_le_bytes([db_len_bytes[0], db_len_bytes[1]]));
            let db_slice = bytes
                .get(cursor..cursor + db_len)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            cursor += db_len;
            let db_str = std::str::from_utf8(db_slice)
                .map_err(|_| ControlAppendBatchCodecError::InvalidDatabaseAlias)?;
            let database = riffdb_types::DatabaseAlias::new(db_str)
                .map_err(|_| ControlAppendBatchCodecError::InvalidDatabaseAlias)?;

            let payload_len_bytes = bytes
                .get(cursor..cursor + 4)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            cursor += 4;
            let payload_len = usize::try_from(u32::from_le_bytes([
                payload_len_bytes[0],
                payload_len_bytes[1],
                payload_len_bytes[2],
                payload_len_bytes[3],
            ]))
            .map_err(|_| ControlAppendBatchCodecError::PayloadTooLarge)?;
            if payload_len == 0 || payload_len > MAX_CONTROL_APPEND_REQUEST_BYTES_V1 {
                return Err(ControlAppendBatchCodecError::PayloadTooLarge);
            }
            let payload = bytes
                .get(cursor..cursor + payload_len)
                .ok_or(ControlAppendBatchCodecError::Malformed)?
                .to_vec();
            cursor += payload_len;
            items.push(ControlAppendBatchItemV1 { database, payload });
        }
        if cursor != bytes.len() {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        Ok(Self { items })
    }
}

/// Per-item transport status inside a [`ControlAppendBatchResponseV1`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ControlAppendBatchReplyStatusV1 {
    /// Handler ran and produced encoded `ControlAppendResponseV1` bytes.
    Ok = 0,
    /// Target database had no ready control endpoint on the receiving node.
    DatabaseUnavailable = 1,
    /// Target database handler exceeded the batch deadline.
    Timeout = 2,
}

impl ControlAppendBatchReplyStatusV1 {
    const fn from_u8(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Ok),
            1 => Some(Self::DatabaseUnavailable),
            2 => Some(Self::Timeout),
            _ => None,
        }
    }
}

/// One ordered reply entry inside [`ControlAppendBatchResponseV1`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlAppendBatchReplyItemV1 {
    /// Transport status for this batch slot.
    pub status: ControlAppendBatchReplyStatusV1,
    /// Encoded `ControlAppendResponseV1` bytes when `status == Ok`; empty otherwise.
    pub payload: Vec<u8>,
}

/// Bounded canonical transport response to [`ControlAppendBatchRequestV1`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlAppendBatchResponseV1 {
    /// Ordered reply entries matching the request's item order (`1..=64`).
    pub items: Vec<ControlAppendBatchReplyItemV1>,
}

impl ControlAppendBatchResponseV1 {
    /// Encodes this batch response into its canonical wire representation.
    pub fn encode(&self) -> Result<Vec<u8>, ControlAppendBatchCodecError> {
        if self.items.is_empty() {
            return Err(ControlAppendBatchCodecError::Empty);
        }
        if self.items.len() > MAX_CONTROL_APPEND_BATCH_ITEMS_V1 {
            return Err(ControlAppendBatchCodecError::TooManyItems);
        }
        let mut total = CONTROL_APPEND_BATCH_HEADER_BYTES_V1;
        for item in &self.items {
            match item.status {
                ControlAppendBatchReplyStatusV1::Ok => {
                    if item.payload.len() > MAX_CONTROL_SMALL_MESSAGE_BYTES_V1 {
                        return Err(ControlAppendBatchCodecError::PayloadTooLarge);
                    }
                }
                ControlAppendBatchReplyStatusV1::DatabaseUnavailable
                | ControlAppendBatchReplyStatusV1::Timeout => {
                    if !item.payload.is_empty() {
                        return Err(ControlAppendBatchCodecError::Malformed);
                    }
                }
            }
            let entry_len = 5usize
                .checked_add(item.payload.len())
                .ok_or(ControlAppendBatchCodecError::PayloadTooLarge)?;
            total = total
                .checked_add(entry_len)
                .ok_or(ControlAppendBatchCodecError::PayloadTooLarge)?;
            if total > MAX_CONTROL_APPEND_BATCH_BYTES_V1 {
                return Err(ControlAppendBatchCodecError::PayloadTooLarge);
            }
        }
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&CONTROL_APPEND_BATCH_MAGIC_V1);
        out.push(CONTROL_APPEND_BATCH_VERSION_V1);
        out.push(CONTROL_APPEND_BATCH_KIND_RESPONSE_V1);
        let count = u16::try_from(self.items.len())
            .map_err(|_| ControlAppendBatchCodecError::TooManyItems)?;
        out.extend_from_slice(&count.to_le_bytes());
        for item in &self.items {
            out.push(item.status as u8);
            let payload_len = u32::try_from(item.payload.len())
                .map_err(|_| ControlAppendBatchCodecError::PayloadTooLarge)?;
            out.extend_from_slice(&payload_len.to_le_bytes());
            out.extend_from_slice(&item.payload);
        }
        Ok(out)
    }

    /// Strictly decodes a canonical `AppendBatch` response frame.
    pub fn decode(bytes: &[u8]) -> Result<Self, ControlAppendBatchCodecError> {
        if bytes.len() > MAX_CONTROL_APPEND_BATCH_BYTES_V1 {
            return Err(ControlAppendBatchCodecError::PayloadTooLarge);
        }
        if bytes.len() < CONTROL_APPEND_BATCH_HEADER_BYTES_V1 {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        if bytes[0..4] != CONTROL_APPEND_BATCH_MAGIC_V1
            || bytes[4] != CONTROL_APPEND_BATCH_VERSION_V1
            || bytes[5] != CONTROL_APPEND_BATCH_KIND_RESPONSE_V1
        {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        let count = usize::from(u16::from_le_bytes([bytes[6], bytes[7]]));
        if count == 0 {
            return Err(ControlAppendBatchCodecError::Empty);
        }
        if count > MAX_CONTROL_APPEND_BATCH_ITEMS_V1 {
            return Err(ControlAppendBatchCodecError::TooManyItems);
        }
        let mut cursor = CONTROL_APPEND_BATCH_HEADER_BYTES_V1;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let status_byte = *bytes
                .get(cursor)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            cursor += 1;
            let status = ControlAppendBatchReplyStatusV1::from_u8(status_byte)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            let payload_len_bytes = bytes
                .get(cursor..cursor + 4)
                .ok_or(ControlAppendBatchCodecError::Malformed)?;
            cursor += 4;
            let payload_len = usize::try_from(u32::from_le_bytes([
                payload_len_bytes[0],
                payload_len_bytes[1],
                payload_len_bytes[2],
                payload_len_bytes[3],
            ]))
            .map_err(|_| ControlAppendBatchCodecError::PayloadTooLarge)?;
            match status {
                ControlAppendBatchReplyStatusV1::Ok => {
                    if payload_len > MAX_CONTROL_SMALL_MESSAGE_BYTES_V1 {
                        return Err(ControlAppendBatchCodecError::PayloadTooLarge);
                    }
                }
                ControlAppendBatchReplyStatusV1::DatabaseUnavailable
                | ControlAppendBatchReplyStatusV1::Timeout => {
                    if payload_len != 0 {
                        return Err(ControlAppendBatchCodecError::Malformed);
                    }
                }
            }
            let payload = bytes
                .get(cursor..cursor + payload_len)
                .ok_or(ControlAppendBatchCodecError::Malformed)?
                .to_vec();
            cursor += payload_len;
            items.push(ControlAppendBatchReplyItemV1 { status, payload });
        }
        if cursor != bytes.len() {
            return Err(ControlAppendBatchCodecError::Malformed);
        }
        Ok(Self { items })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOLDEN_APPEND_BATCH_REQUEST_V1: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/control_rpc/append_batch_request_v1.bin"
    ));
    const GOLDEN_APPEND_BATCH_RESPONSE_V1: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/control_rpc/append_batch_response_v1.bin"
    ));

    #[test]
    fn every_path_names_its_own_method_of_the_service() {
        for method in ControlRpcMethodV1::ALL {
            assert_eq!(ControlRpcMethodV1::from_path(method.path()), Some(method));
            assert_eq!(
                ControlRpcRouteV1::from_path(method.path()),
                Some(ControlRpcRouteV1::Single(method))
            );
            assert!(
                method
                    .path()
                    .starts_with(&format!("/{CONTROL_PLANE_SERVICE_V1}/"))
            );
        }
        assert_eq!(
            ControlRpcRouteV1::from_path(CONTROL_APPEND_BATCH_PATH_V1),
            Some(ControlRpcRouteV1::AppendBatch)
        );
        assert_eq!(
            ControlRpcMethodV1::from_path("/riffdb.control.v1.ControlPlaneService/Other"),
            None
        );
        assert_eq!(
            ControlRpcRouteV1::from_path("/riffdb.control.v1.ControlPlaneService/Other"),
            None
        );
    }

    #[test]
    fn append_batch_request_and_response_match_golden_wire_fixtures() {
        let request = ControlAppendBatchRequestV1 {
            items: vec![
                ControlAppendBatchItemV1 {
                    database: riffdb_types::DatabaseAlias::new("alpha").unwrap(),
                    payload: vec![0x0a, 0x02, 0x08, 0x01],
                },
                ControlAppendBatchItemV1 {
                    database: riffdb_types::DatabaseAlias::new("beta").unwrap(),
                    payload: vec![0x0a, 0x02, 0x08, 0x02],
                },
            ],
        };
        let encoded_req = request.encode().unwrap();
        assert_eq!(encoded_req, GOLDEN_APPEND_BATCH_REQUEST_V1);
        assert_eq!(
            ControlAppendBatchRequestV1::decode(&encoded_req).unwrap(),
            request
        );

        let response = ControlAppendBatchResponseV1 {
            items: vec![
                ControlAppendBatchReplyItemV1 {
                    status: ControlAppendBatchReplyStatusV1::Ok,
                    payload: vec![0x08, 0x01],
                },
                ControlAppendBatchReplyItemV1 {
                    status: ControlAppendBatchReplyStatusV1::DatabaseUnavailable,
                    payload: Vec::new(),
                },
                ControlAppendBatchReplyItemV1 {
                    status: ControlAppendBatchReplyStatusV1::Timeout,
                    payload: Vec::new(),
                },
            ],
        };
        let encoded_resp = response.encode().unwrap();
        assert_eq!(encoded_resp, GOLDEN_APPEND_BATCH_RESPONSE_V1);
        assert_eq!(
            ControlAppendBatchResponseV1::decode(&encoded_resp).unwrap(),
            response
        );
    }

    #[test]
    fn append_batch_codec_enforces_bounds_and_canonical_framing() {
        assert_eq!(
            ControlAppendBatchRequestV1 { items: Vec::new() }.encode(),
            Err(ControlAppendBatchCodecError::Empty)
        );
        let too_many = (0..=MAX_CONTROL_APPEND_BATCH_ITEMS_V1)
            .map(|i| ControlAppendBatchItemV1 {
                database: riffdb_types::DatabaseAlias::new(format!("db-{i}")).unwrap(),
                payload: vec![1],
            })
            .collect();
        assert_eq!(
            ControlAppendBatchRequestV1 { items: too_many }.encode(),
            Err(ControlAppendBatchCodecError::TooManyItems)
        );
        let oversized = ControlAppendBatchRequestV1 {
            items: vec![ControlAppendBatchItemV1 {
                database: riffdb_types::DatabaseAlias::new("alpha").unwrap(),
                payload: vec![0x55; MAX_CONTROL_APPEND_BATCH_BYTES_V1],
            }],
        };
        assert_eq!(
            oversized.encode(),
            Err(ControlAppendBatchCodecError::PayloadTooLarge)
        );
        // Trailing bytes are rejected.
        let mut with_trailing = GOLDEN_APPEND_BATCH_REQUEST_V1.to_vec();
        with_trailing.push(0x00);
        assert_eq!(
            ControlAppendBatchRequestV1::decode(&with_trailing),
            Err(ControlAppendBatchCodecError::Malformed)
        );
        // Invalid alias in wire bytes is rejected.
        let mut bad_alias = Vec::new();
        bad_alias.extend_from_slice(&CONTROL_APPEND_BATCH_MAGIC_V1);
        bad_alias.push(CONTROL_APPEND_BATCH_VERSION_V1);
        bad_alias.push(CONTROL_APPEND_BATCH_KIND_REQUEST_V1);
        bad_alias.extend_from_slice(&1u16.to_le_bytes());
        bad_alias.extend_from_slice(&6u16.to_le_bytes());
        bad_alias.extend_from_slice(b"../bad");
        bad_alias.extend_from_slice(&1u32.to_le_bytes());
        bad_alias.push(0x01);
        assert_eq!(
            ControlAppendBatchRequestV1::decode(&bad_alias),
            Err(ControlAppendBatchCodecError::InvalidDatabaseAlias)
        );
        // Non-empty payload on DatabaseUnavailable reply is rejected.
        assert_eq!(
            ControlAppendBatchResponseV1 {
                items: vec![ControlAppendBatchReplyItemV1 {
                    status: ControlAppendBatchReplyStatusV1::DatabaseUnavailable,
                    payload: vec![0x01],
                }],
            }
            .encode(),
            Err(ControlAppendBatchCodecError::Malformed)
        );
    }
}
