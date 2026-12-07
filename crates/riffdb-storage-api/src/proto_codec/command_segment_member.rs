//! One command of a stored segment, decoded alone.
//!
//! A locator lookup needs one command of a segment and the segment's identity,
//! never its other members. This walks the canonical wire form to the named
//! member and decodes only that member. The envelope identity, length and
//! checksum are checked as the full decoder checks them, and the segment digest
//! is recomputed over the stored body bytes, so every byte of the segment is
//! still proven. The segment-wide rules that span members (contiguous order,
//! prefix chaining, the manifest and the V7 discriminator rule) are what the
//! writer proved before computing that digest; the full decoder still checks
//! them wherever a whole segment is read. A legacy or historical envelope
//! takes the full decoder.

use prost::Message;
use riffdb_proto::durable::ReadableRecordMessage;
use riffdb_proto::envelope::{MAX_STORED_ENVELOPE_BYTES, payload_crc32c};
use riffdb_proto::storage::v1 as wire;
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId};

use super::command_segment::{
    COMMAND_SEGMENT_V3, COMMAND_SEGMENT_V4, COMMAND_SEGMENT_V5, COMMAND_SEGMENT_V6,
    COMMAND_SEGMENT_V7, COMMAND_SEGMENT_V8, SEGMENT_DIGEST_LABEL, capsule_v4_from_proto,
    capsule_v5_from_proto, capsule_v6_from_proto, capsule_v7_from_proto,
    capsule_v8_member_from_proto, capsule_v9_member_from_proto, component_digest,
    decode_command_segment_v1,
};
use super::{DurableCodecError, readable_record_registry};
use crate::{CommandSegmentDigestV1, StoredCommandCapsuleV2};

/// The compact envelope header: magic, version, tag, revision, length, CRC.
const COMPACT_HEADER_BYTES: usize = riffdb_proto::envelope::COMPACT_RECORD_HEADER_V2_BYTES;

/// The verified identity of one stored segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommandSegmentIdentityV1 {
    database_id: DatabaseId,
    history_incarnation: u64,
    first: CommitSequence,
    last: CommitSequence,
    first_administration: AdministrationSequence,
    last_administration: AdministrationSequence,
    command_count: usize,
    segment_digest: CommandSegmentDigestV1,
}

impl CommandSegmentIdentityV1 {
    /// The database bound into the segment.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// The segment's retained-history incarnation.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// The segment's first command sequence.
    #[must_use]
    pub const fn first_commit_sequence(&self) -> CommitSequence {
        self.first
    }

    /// The segment's last command sequence.
    #[must_use]
    pub const fn last_commit_sequence(&self) -> CommitSequence {
        self.last
    }

    /// The number of commands the segment holds.
    #[must_use]
    pub const fn command_count(&self) -> usize {
        self.command_count
    }

    /// The verified segment digest.
    #[must_use]
    pub const fn segment_digest(&self) -> CommandSegmentDigestV1 {
        self.segment_digest
    }
}

/// One command of a segment with the segment identity that binds it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandSegmentMemberV1 {
    identity: CommandSegmentIdentityV1,
    encoded_member_bytes: usize,
    command: StoredCommandCapsuleV2,
}

impl CommandSegmentMemberV1 {
    /// The identity of the segment holding the member.
    #[must_use]
    pub const fn identity(&self) -> &CommandSegmentIdentityV1 {
        &self.identity
    }

    /// The member's share of the stored bytes: its own wire bytes, or an
    /// even share of the segment where the full decoder answered.
    #[must_use]
    pub const fn encoded_member_bytes(&self) -> usize {
        self.encoded_member_bytes
    }

    /// The decoded member.
    #[must_use]
    pub const fn command(&self) -> &StoredCommandCapsuleV2 {
        &self.command
    }
}

/// A member lookup: the member, or the verified identity of a segment that
/// ends before the requested ordinal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommandSegmentMemberLookupV1 {
    /// The segment holds the requested member.
    Found(Box<CommandSegmentMemberV1>),
    /// The segment holds fewer commands. Whether that is absence or
    /// corruption is the caller's: a locator names only a member that exists.
    PastEnd(CommandSegmentIdentityV1),
}

impl CommandSegmentMemberLookupV1 {
    /// The verified identity of the segment.
    #[must_use]
    pub const fn identity(&self) -> &CommandSegmentIdentityV1 {
        match self {
            Self::Found(member) => &member.identity,
            Self::PastEnd(identity) => identity,
        }
    }
}

/// Decodes command `ordinal` of one stored segment and the segment identity,
/// without decoding its other members.
pub fn decode_command_segment_member_v1(
    encoded: &[u8],
    ordinal: usize,
) -> Result<CommandSegmentMemberLookupV1, DurableCodecError> {
    let Some((variant, payload)) = current_compact_payload(encoded)? else {
        return full_decode_member(encoded, ordinal);
    };
    let (body, digest) = outer_fields(payload)?;
    let digest = CommandSegmentDigestV1::from_bytes(digest);
    if component_digest(SEGMENT_DIGEST_LABEL, body) != digest {
        return Err(DurableCodecError::corrupt());
    }
    let header = walk_body(body, ordinal)?;
    let identity = CommandSegmentIdentityV1::from_header(&header, digest)?;
    let Some(member) = header.member else {
        return Ok(CommandSegmentMemberLookupV1::PastEnd(identity));
    };
    let command = decode_member(variant, member)?;
    identity
        .admit(command, ordinal, member.len())
        .map(|member| CommandSegmentMemberLookupV1::Found(Box::new(member)))
}

#[derive(Clone, Copy)]
enum Variant {
    V3,
    V4,
    V5,
    V6,
    V7,
    V8,
}

/// The payload of a compact envelope written with the current schema of a
/// V3 to V8 segment, after the identity, bound and checksum checks; `None`
/// for any other framing, which the full decoder owns.
fn current_compact_payload(encoded: &[u8]) -> Result<Option<(Variant, &[u8])>, DurableCodecError> {
    if encoded.len() > MAX_STORED_ENVELOPE_BYTES {
        return Ok(None);
    }
    let Some(record_type) = readable_record_registry().peek_compact_record_type(encoded) else {
        return Ok(None);
    };
    let (variant, schema) = match record_type {
        COMMAND_SEGMENT_V8 => (Variant::V8, wire::StoredCommandSegmentV8::record_schema()),
        COMMAND_SEGMENT_V7 => (Variant::V7, wire::StoredCommandSegmentV7::record_schema()),
        COMMAND_SEGMENT_V6 => (Variant::V6, wire::StoredCommandSegmentV6::record_schema()),
        COMMAND_SEGMENT_V5 => (Variant::V5, wire::StoredCommandSegmentV5::record_schema()),
        COMMAND_SEGMENT_V4 => (Variant::V4, wire::StoredCommandSegmentV4::record_schema()),
        COMMAND_SEGMENT_V3 => (Variant::V3, wire::StoredCommandSegmentV3::record_schema()),
        _ => return Ok(None),
    };
    let header = encoded
        .get(..COMPACT_HEADER_BYTES)
        .ok_or_else(DurableCodecError::corrupt)?;
    if header[5] != schema.compact_tag()
        || u16::from_be_bytes([header[6], header[7]]) != schema.schema_revision()
    {
        return Ok(None);
    }
    let length = usize::try_from(u32::from_be_bytes([
        header[8], header[9], header[10], header[11],
    ]))
    .map_err(|_| DurableCodecError::corrupt())?;
    let payload = &encoded[COMPACT_HEADER_BYTES..];
    if payload.len() != length || payload.len() > schema.max_payload_bytes() {
        return Err(DurableCodecError::corrupt());
    }
    if payload_crc32c(payload)
        != u32::from_be_bytes([header[12], header[13], header[14], header[15]])
    {
        return Err(DurableCodecError::corrupt());
    }
    Ok(Some((variant, payload)))
}

/// One protobuf field of a canonical message.
enum Field<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

/// A strict cursor over canonical protobuf bytes.
struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn varint(&mut self) -> Result<u64, DurableCodecError> {
        let before = self.bytes.len();
        let value = prost::encoding::decode_varint(&mut self.bytes)
            .map_err(|_| DurableCodecError::corrupt())?;
        // A padded varint is not the canonical encoding the digest covers.
        if before - self.bytes.len() != prost::encoding::encoded_len_varint(value) {
            return Err(DurableCodecError::corrupt());
        }
        Ok(value)
    }

    /// The next field number and value, or `None` at the end.
    fn field(&mut self) -> Result<Option<(u64, Field<'a>)>, DurableCodecError> {
        if self.bytes.is_empty() {
            return Ok(None);
        }
        let key = self.varint()?;
        let number = key >> 3;
        let value = match key & 7 {
            0 => Field::Varint(self.varint()?),
            2 => {
                let length =
                    usize::try_from(self.varint()?).map_err(|_| DurableCodecError::corrupt())?;
                let (value, rest) = self
                    .bytes
                    .split_at_checked(length)
                    .ok_or_else(DurableCodecError::corrupt)?;
                self.bytes = rest;
                Field::Bytes(value)
            }
            _ => return Err(DurableCodecError::corrupt()),
        };
        Ok(Some((number, value)))
    }
}

/// The two outer fields, in order: the body and the 32-byte digest.
fn outer_fields(payload: &[u8]) -> Result<(&[u8], [u8; 32]), DurableCodecError> {
    let mut cursor = Cursor { bytes: payload };
    let Some((1, Field::Bytes(body))) = cursor.field()? else {
        return Err(DurableCodecError::corrupt());
    };
    let Some((2, Field::Bytes(digest))) = cursor.field()? else {
        return Err(DurableCodecError::corrupt());
    };
    if cursor.field()?.is_some() {
        return Err(DurableCodecError::corrupt());
    }
    let digest = digest
        .try_into()
        .map_err(|_| DurableCodecError::corrupt())?;
    Ok((body, digest))
}

#[derive(Default)]
struct BodyHeader<'a> {
    database_id: Option<&'a [u8]>,
    history_incarnation: u64,
    first_commit_sequence: u64,
    last_commit_sequence: u64,
    first_administration_sequence: u64,
    last_administration_sequence: u64,
    command_count: usize,
    member: Option<&'a [u8]>,
    manifest: bool,
}

/// Walks the body's fields in canonical order, keeping the scalar identity
/// and the bytes of member `ordinal` only.
fn walk_body(body: &[u8], ordinal: usize) -> Result<BodyHeader<'_>, DurableCodecError> {
    let mut header = BodyHeader::default();
    let mut cursor = Cursor { bytes: body };
    let mut last_number = 0;
    while let Some((number, field)) = cursor.field()? {
        // Fields ascend; only the repeated commands field (8) repeats.
        if number < last_number || (number == last_number && number != 8) {
            return Err(DurableCodecError::corrupt());
        }
        last_number = number;
        match (number, field) {
            (1, Field::Bytes(value)) if !value.is_empty() => header.database_id = Some(value),
            // Proto3 omits a zero scalar; a present zero is not canonical.
            (2, Field::Varint(value)) if value != 0 => header.history_incarnation = value,
            (3, Field::Bytes(value)) if value.len() == 32 => {}
            (4, Field::Varint(value)) if value != 0 => header.first_commit_sequence = value,
            (5, Field::Varint(value)) if value != 0 => header.last_commit_sequence = value,
            (6, Field::Varint(value)) if value != 0 => {
                header.first_administration_sequence = value;
            }
            (7, Field::Varint(value)) if value != 0 => {
                header.last_administration_sequence = value;
            }
            (8, Field::Bytes(value)) => {
                if header.command_count == ordinal {
                    header.member = Some(value);
                }
                header.command_count += 1;
                if header.command_count > crate::MAX_STAGED_COMMANDS {
                    return Err(DurableCodecError::corrupt());
                }
            }
            (9, Field::Bytes(_)) => header.manifest = true,
            _ => return Err(DurableCodecError::corrupt()),
        }
    }
    Ok(header)
}

/// Decodes one member's canonical bytes as its segment variant's capsule.
fn decode_member(
    variant: Variant,
    bytes: &[u8],
) -> Result<StoredCommandCapsuleV2, DurableCodecError> {
    fn canonical<M: Message + Default>(bytes: &[u8]) -> Result<M, DurableCodecError> {
        let value = M::decode(bytes).map_err(|_| DurableCodecError::corrupt())?;
        if value.encoded_len() != bytes.len() || value.encode_to_vec() != bytes {
            return Err(DurableCodecError::corrupt());
        }
        Ok(value)
    }
    match variant {
        Variant::V3 => capsule_v4_from_proto(canonical(bytes)?),
        Variant::V4 => capsule_v5_from_proto(canonical(bytes)?),
        Variant::V5 => capsule_v6_from_proto(canonical(bytes)?),
        Variant::V6 => capsule_v7_from_proto(canonical(bytes)?),
        Variant::V7 => capsule_v8_member_from_proto(canonical(bytes)?),
        Variant::V8 => capsule_v9_member_from_proto(canonical(bytes)?),
    }
}

impl CommandSegmentIdentityV1 {
    fn from_header(
        header: &BodyHeader<'_>,
        segment_digest: CommandSegmentDigestV1,
    ) -> Result<Self, DurableCodecError> {
        let corrupt = DurableCodecError::corrupt;
        let database_id = header
            .database_id
            .and_then(|bytes| <[u8; 16]>::try_from(bytes).ok())
            .ok_or_else(corrupt)?;
        let identity = Self {
            database_id: DatabaseId::from_bytes(database_id).map_err(|_| corrupt())?,
            history_incarnation: header.history_incarnation,
            first: CommitSequence::new(header.first_commit_sequence).ok_or_else(corrupt)?,
            last: CommitSequence::new(header.last_commit_sequence).ok_or_else(corrupt)?,
            first_administration: AdministrationSequence::new(header.first_administration_sequence)
                .ok_or_else(corrupt)?,
            last_administration: AdministrationSequence::new(header.last_administration_sequence)
                .ok_or_else(corrupt)?,
            command_count: header.command_count,
            segment_digest,
        };
        let count = u64::try_from(identity.command_count).map_err(|_| corrupt())?;
        if !header.manifest
            || identity.history_incarnation < crate::HISTORY_INCARNATION_INITIAL
            || count == 0
            || identity.first.get().checked_add(count - 1) != Some(identity.last.get())
            || identity.first_administration > identity.last_administration
        {
            return Err(corrupt());
        }
        Ok(identity)
    }

    /// Binds one decoded member to this identity: its sequence is the
    /// segment's first plus its ordinal, and its audits lie in the
    /// segment's administration range.
    fn admit(
        self,
        command: StoredCommandCapsuleV2,
        ordinal: usize,
        encoded_member_bytes: usize,
    ) -> Result<CommandSegmentMemberV1, DurableCodecError> {
        let offset = u64::try_from(ordinal).map_err(|_| DurableCodecError::corrupt())?;
        let base = command.base();
        if self.first.get().checked_add(offset) != Some(command.commit_sequence().get())
            || [base.started_audit(), base.terminal_audit()]
                .iter()
                .any(|audit| {
                    audit.administration_sequence() < self.first_administration
                        || audit.administration_sequence() > self.last_administration
                })
        {
            return Err(DurableCodecError::corrupt());
        }
        Ok(CommandSegmentMemberV1 {
            identity: self,
            encoded_member_bytes,
            command,
        })
    }
}

/// The full decoder's answer for framings the member walk does not own.
fn full_decode_member(
    encoded: &[u8],
    ordinal: usize,
) -> Result<CommandSegmentMemberLookupV1, DurableCodecError> {
    let segment = decode_command_segment_v1(encoded)?.into_parts().0;
    let identity = CommandSegmentIdentityV1 {
        database_id: segment.database_id(),
        history_incarnation: segment.history_incarnation(),
        first: segment.first_commit_sequence(),
        last: segment.last_commit_sequence(),
        first_administration: segment.first_administration_sequence(),
        last_administration: segment.last_administration_sequence(),
        command_count: segment.commands().len(),
        segment_digest: segment.segment_digest(),
    };
    let Some(command) = segment.commands().get(ordinal).cloned() else {
        return Ok(CommandSegmentMemberLookupV1::PastEnd(identity));
    };
    Ok(CommandSegmentMemberLookupV1::Found(Box::new(
        CommandSegmentMemberV1 {
            identity,
            encoded_member_bytes: encoded.len().div_ceil(segment.commands().len()),
            command,
        },
    )))
}
