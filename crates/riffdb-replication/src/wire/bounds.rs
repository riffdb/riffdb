//! Element-count bounds checked on the wire bytes before a request is decoded.
//!
//! A request's byte bound alone does not bound the memory its decoding takes:
//! an empty repeated element costs two bytes on the wire and a whole struct
//! once decoded. Every repeated field a control request can carry is counted
//! here, by walking the protobuf wire format without decoding it, and a
//! request with more elements than its schema allows is refused. Repeated
//! occurrences of a singular message field merge when decoded, so the counts
//! are kept per log entry, and per snapshot, across every occurrence.

use prost::bytes::Buf as _;
use prost::encoding::{WireType, decode_key, decode_varint};
use riffdb_proto::control::{MAX_CONTROL_APPEND_ENTRIES_V1, MAX_CONTROL_RPC_RECORD_BYTES_V1};
use riffdb_storage_api::control_store::{MAX_CONTROL_CONFIGURATIONS_V1, MAX_CONTROL_MEMBERS_V1};

/// Nesting no control message exceeds.
const MAX_DEPTH: usize = 8;

/// The messages whose fields lead to a repeated field.
#[derive(Clone, Copy)]
enum Shape {
    AppendRequest,
    LogEntry,
    SnapshotRequest,
    Snapshot,
    StateMachine,
    Membership,
    Configuration,
}

/// Elements counted in one log entry, or in one snapshot.
#[derive(Default)]
struct Counts {
    configurations: usize,
    members: usize,
    voters: usize,
    high_water: usize,
}

impl Counts {
    const fn within(&self) -> bool {
        self.configurations <= MAX_CONTROL_CONFIGURATIONS_V1
            && self.members <= MAX_CONTROL_MEMBERS_V1
            && self.voters <= MAX_CONTROL_CONFIGURATIONS_V1 * MAX_CONTROL_MEMBERS_V1
            && self.high_water <= MAX_CONTROL_MEMBERS_V1
    }
}

/// The wire bytes are malformed or carry too many elements.
pub(super) struct OverBound;

/// Checks an append request: at most the batch bound of entries, each within
/// the record bound and its own element bounds.
pub(super) fn check_append(bytes: &[u8]) -> Result<(), OverBound> {
    let mut entries = 0_usize;
    walk(
        bytes,
        Shape::AppendRequest,
        &mut Counts::default(),
        &mut entries,
        0,
    )
}

/// Checks an install-snapshot request against the snapshot's element bounds.
pub(super) fn check_snapshot(bytes: &[u8]) -> Result<(), OverBound> {
    walk(
        bytes,
        Shape::SnapshotRequest,
        &mut Counts::default(),
        &mut 0,
        0,
    )
}

fn walk(
    mut bytes: &[u8],
    shape: Shape,
    counts: &mut Counts,
    entries: &mut usize,
    depth: usize,
) -> Result<(), OverBound> {
    if depth > MAX_DEPTH {
        return Err(OverBound);
    }
    while bytes.has_remaining() {
        let (field, wire_type) = decode_key(&mut bytes).map_err(|_| OverBound)?;
        let payload = match wire_type {
            WireType::Varint => {
                decode_varint(&mut bytes).map_err(|_| OverBound)?;
                None
            }
            WireType::SixtyFourBit => Some(take(&mut bytes, 8)?),
            WireType::ThirtyTwoBit => Some(take(&mut bytes, 4)?),
            WireType::LengthDelimited => {
                let len = decode_varint(&mut bytes).map_err(|_| OverBound)?;
                let len = usize::try_from(len).map_err(|_| OverBound)?;
                Some(take(&mut bytes, len)?)
            }
            WireType::StartGroup | WireType::EndGroup => return Err(OverBound),
        };
        let length_delimited = matches!(wire_type, WireType::LengthDelimited);
        match (shape, field) {
            (Shape::AppendRequest, 4) => {
                *entries += 1;
                let entry = payload.filter(|_| length_delimited).ok_or(OverBound)?;
                if *entries > MAX_CONTROL_APPEND_ENTRIES_V1
                    || entry.len() > MAX_CONTROL_RPC_RECORD_BYTES_V1
                {
                    return Err(OverBound);
                }
                walk(
                    entry,
                    Shape::LogEntry,
                    &mut Counts::default(),
                    entries,
                    depth + 1,
                )?;
            }
            (Shape::AppendRequest, 6) | (Shape::SnapshotRequest, 4) => {
                counts.high_water += 1;
            }
            (Shape::LogEntry, 6)
            | (Shape::SnapshotRequest, 3)
            | (Shape::Snapshot, 3)
            | (Shape::StateMachine, 3) => {
                let child = match shape {
                    Shape::LogEntry | Shape::StateMachine => Shape::Membership,
                    Shape::SnapshotRequest => Shape::Snapshot,
                    _ => Shape::StateMachine,
                };
                let inner = payload.filter(|_| length_delimited).ok_or(OverBound)?;
                walk(inner, child, counts, entries, depth + 1)?;
            }
            (Shape::Membership, 1) => {
                counts.configurations += 1;
                let inner = payload.filter(|_| length_delimited).ok_or(OverBound)?;
                if counts.within() {
                    walk(inner, Shape::Configuration, counts, entries, depth + 1)?;
                }
            }
            (Shape::Membership, 2) => counts.members += 1,
            (Shape::Configuration, 1) => match payload {
                // Packed: one varint per voter.
                Some(mut packed) if length_delimited => {
                    while packed.has_remaining() {
                        decode_varint(&mut packed).map_err(|_| OverBound)?;
                        counts.voters += 1;
                        if !counts.within() {
                            return Err(OverBound);
                        }
                    }
                }
                _ => counts.voters += 1,
            },
            _ => {}
        }
        if !counts.within() {
            return Err(OverBound);
        }
    }
    Ok(())
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8], OverBound> {
    if bytes.len() < len {
        return Err(OverBound);
    }
    let (taken, rest) = bytes.split_at(len);
    *bytes = rest;
    Ok(taken)
}
