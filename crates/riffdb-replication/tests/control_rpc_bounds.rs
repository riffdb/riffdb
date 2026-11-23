//! The control RPCs bound element counts, not only bytes: a request of many
//! tiny repeated elements is refused before it is decoded, so a holder of a
//! replication credential cannot turn a request's byte bound into a hundred
//! times as much memory. Peak resident memory is read from the process; this
//! file holds one test so no other test shares its process high-water mark.
#![cfg(target_os = "linux")]

use riffdb_proto::control::{
    MAX_CONTROL_APPEND_REQUEST_BYTES_V1, MAX_CONTROL_SNAPSHOT_REQUEST_BYTES_V1,
};
use riffdb_replication::rpc::{ControlRpcMethod, ControlRpcRefusal};
use riffdb_replication::wire::decode_request;

/// The process's peak resident memory, in KiB.
fn peak_resident_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap()
}

/// Appends field `field` as a length-delimited element carrying `payload`.
fn wrap(field: u8, payload: &[u8], into: &mut Vec<u8>) {
    into.push((field << 3) | 2);
    let mut len = payload.len();
    loop {
        let byte = (len & 0x7f) as u8;
        len >>= 7;
        if len == 0 {
            into.push(byte);
            break;
        }
        into.push(byte | 0x80);
    }
    into.extend_from_slice(payload);
}

/// `count` empty elements of field `field`.
fn empties(field: u8, count: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(2 * count);
    for _ in 0..count {
        wrap(field, &[], &mut bytes);
    }
    bytes
}

fn nest(fields: &[u8], payload: Vec<u8>) -> Vec<u8> {
    fields.iter().rev().fold(payload, |inner, field| {
        let mut outer = Vec::with_capacity(inner.len() + 8);
        wrap(*field, &inner, &mut outer);
        outer
    })
}

#[test]
fn many_tiny_elements_are_refused_before_they_are_decoded() {
    let before = peak_resident_kib();

    // An append of empty entries (field 4) filling the request's byte bound.
    let append = empties(4, MAX_CONTROL_APPEND_REQUEST_BYTES_V1 / 2);
    assert!(append.len() <= MAX_CONTROL_APPEND_REQUEST_BYTES_V1);
    assert_eq!(
        decode_request(ControlRpcMethod::Append, &append).err(),
        Some(ControlRpcRefusal::InvalidRequest)
    );

    // One entry whose membership (field 6) holds a record's worth of empty
    // members (field 2).
    let entry = nest(&[4, 6], empties(2, 30 * 1024));
    assert_eq!(
        decode_request(ControlRpcMethod::Append, &entry).err(),
        Some(ControlRpcRefusal::InvalidRequest)
    );

    // A snapshot (field 3) whose state (3) and membership (3) hold as many
    // empty configurations (field 1).
    let snapshot = nest(
        &[3, 3, 3],
        empties(1, (MAX_CONTROL_SNAPSHOT_REQUEST_BYTES_V1 - 64) / 2),
    );
    assert!(snapshot.len() <= MAX_CONTROL_SNAPSHOT_REQUEST_BYTES_V1);
    assert_eq!(
        decode_request(ControlRpcMethod::InstallSnapshot, &snapshot).err(),
        Some(ControlRpcRefusal::InvalidRequest)
    );

    let grown = peak_resident_kib().saturating_sub(before);
    // The requests themselves are a few MiB; decoding them element by
    // element takes hundreds of MiB.
    assert!(
        grown < 48 * 1024,
        "refusing the requests grew peak memory by {grown} KiB"
    );
}
