//! The member decoder against the full segment decoder: on every input both
//! accept or both refuse, and an accepted member is the full decoder's member
//! with the same segment identity.
// req: TXN-042, STO-032

use super::*;

/// Probed ordinals past the last command; bounded like every other loop here.
const PAST_END_PROBES: usize = 2;
/// Mutations per vector; each decodes once fully and once per probed ordinal.
const MUTATIONS: usize = 1_500;
/// Bound on a mutated input, so an insertion cannot grow it without limit.
const MAX_INPUT_BYTES: usize = 64 * 1024;

fn wire_vector(fixture: &str, record_type: &str) -> Vec<u8> {
    let (_, hex) = fixture
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .find(|(name, _)| *name == record_type)
        .expect("the fixture holds the vector");
    (0..hex.len() / 2)
        .map(|index| u8::from_str_radix(&hex[2 * index..2 * index + 2], 16).expect("hex digit"))
        .collect()
}

fn two_command_segment() -> Vec<u8> {
    let first_atomic = sample::atomic_record_set();
    let second_sequence = CommitSequence::first()
        .checked_next()
        .expect("second commit sequence");
    let second_atomic = sample::atomic_record_set_at(
        second_sequence,
        riffdb_types::RequestId::from_bytes(sample::uuid_v7(0x61)).expect("second request"),
        riffdb_types::ProvenanceId::from_bytes(sample::uuid_v7(0x62)).expect("second provenance"),
    );
    let first = crate::StoredCommandCapsuleV2::new(
        sample_command_capsule_v1_from_atomic(&first_atomic, AdministrationSequence::first()),
        first_atomic.events().to_vec(),
        first_atomic.index_epochs().to_vec(),
    )
    .expect("first capsule");
    let second = crate::StoredCommandCapsuleV2::new(
        sample_command_capsule_v1_from_atomic(
            &second_atomic,
            AdministrationSequence::new(3).expect("third administration sequence"),
        ),
        second_atomic.events().to_vec(),
        second_atomic.index_epochs().to_vec(),
    )
    .expect("second capsule");
    let first_sequence = first.commit_sequence();
    let manifest = crate::CommandSegmentManifestV1::new(vec![
        crate::CommandDerivedIndexManifestEntryV1::new(
            crate::CommandDerivedIndexKindV1::Idempotency,
            crate::CommandDerivedMemberV1::Command,
            vec![0x01, 0x02],
            0,
            0,
            first_sequence,
        )
        .expect("first entry"),
        crate::CommandDerivedIndexManifestEntryV1::new(
            crate::CommandDerivedIndexKindV1::Provenance,
            crate::CommandDerivedMemberV1::Command,
            vec![0x03],
            1,
            0,
            first_sequence,
        )
        .expect("second entry"),
    ])
    .expect("manifest");
    let draft = crate::StoredCommandSegmentV1::new(
        sample::database_id(),
        crate::HISTORY_INCARNATION_INITIAL,
        Some(crate::CommandSegmentDigestV1::from_bytes([0x91; 32])),
        vec![first, second],
        manifest,
        crate::CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .expect("draft segment");
    let (_, encoded) = seal_and_encode_command_segment_v1(draft).expect("segment seals");
    encoded.as_bytes().to_vec()
}

/// Both decoders agree on `bytes` at every ordinal up to past the end.
fn assert_agrees(bytes: &[u8]) {
    let full = decode_command_segment_v1(bytes).map(|decoded| decoded.into_parts().0);
    let commands = full.as_ref().map_or(1, |segment| segment.commands().len());
    for ordinal in 0..commands + PAST_END_PROBES {
        let member = decode_command_segment_member_v1(bytes, ordinal);
        match (&full, member) {
            (Ok(segment), Ok(lookup)) => {
                let identity = lookup.identity();
                assert_eq!(identity.database_id(), segment.database_id());
                assert_eq!(
                    identity.history_incarnation(),
                    segment.history_incarnation()
                );
                assert_eq!(
                    identity.first_commit_sequence(),
                    segment.first_commit_sequence()
                );
                assert_eq!(
                    identity.last_commit_sequence(),
                    segment.last_commit_sequence()
                );
                assert_eq!(identity.command_count(), segment.commands().len());
                assert_eq!(identity.segment_digest(), segment.segment_digest());
                match (lookup, segment.commands().get(ordinal)) {
                    (CommandSegmentMemberLookupV1::Found(member), Some(expected)) => {
                        assert_eq!(member.command(), expected);
                    }
                    (CommandSegmentMemberLookupV1::PastEnd(_), None) => {}
                    _ => panic!("ordinal {ordinal}: member presence differs"),
                }
            }
            (Err(_), Err(_)) => {}
            (Ok(_), Err(error)) => {
                panic!("ordinal {ordinal}: the member decoder refused a valid segment: {error:?}")
            }
            (Err(_), Ok(_)) => {
                panic!("ordinal {ordinal}: the member decoder accepted a refused segment")
            }
        }
    }
}

/// A fixed xorshift sequence: the property's inputs are reproducible.
struct Mutator(u64);

impl Mutator {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound.max(1)).expect("bound fits"))
            .expect("index fits")
    }

    fn mutate(&mut self, original: &[u8]) -> Vec<u8> {
        let mut bytes = original.to_vec();
        for _ in 0..=self.below(3) {
            let at = self.below(bytes.len());
            match self.below(5) {
                0 => bytes[at] ^= 1 << self.below(8),
                1 => bytes[at] = u8::try_from(self.below(256)).expect("byte"),
                2 => bytes.truncate(at),
                3 if bytes.len() < MAX_INPUT_BYTES => {
                    bytes.insert(at, u8::try_from(self.below(256)).expect("byte"));
                }
                _ if !bytes.is_empty() => {
                    bytes.remove(at.min(bytes.len() - 1));
                }
                _ => {}
            }
            if bytes.is_empty() {
                break;
            }
        }
        bytes
    }
}

fn vectors() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("V3 two commands", two_command_segment()),
        (
            "V6 frozen",
            wire_vector(
                include_str!(
                    "../../../../../fixtures/proto/durable-command-prefix-v7-wire-vectors.txt"
                ),
                "riffdb.storage.v1.StoredCommandSegmentV6",
            ),
        ),
        (
            "V7 frozen",
            wire_vector(
                include_str!(
                    "../../../../../fixtures/proto/durable-saga-compensation-v8-wire-vectors.txt"
                ),
                "riffdb.storage.v1.StoredCommandSegmentV7",
            ),
        ),
    ]
}

#[test]
fn member_decode_returns_the_full_decoders_member_and_identity() {
    for (name, bytes) in vectors() {
        let segment = decode_command_segment_v1(&bytes)
            .unwrap_or_else(|error| panic!("{name} decodes: {error:?}"))
            .into_parts()
            .0;
        for (ordinal, expected) in segment.commands().iter().enumerate() {
            let CommandSegmentMemberLookupV1::Found(member) =
                decode_command_segment_member_v1(&bytes, ordinal).expect("member decodes")
            else {
                panic!("{name}: member {ordinal} is present");
            };
            assert_eq!(member.command(), expected, "{name} member {ordinal}");
        }
        assert!(matches!(
            decode_command_segment_member_v1(&bytes, segment.commands().len()),
            Ok(CommandSegmentMemberLookupV1::PastEnd(_))
        ));
        assert_agrees(&bytes);
    }
}

#[test]
fn member_decode_agrees_with_the_full_decoder_on_mutated_segments() {
    let mut mutator = Mutator(0x5eed_1015_0420_0001);
    for (_, bytes) in vectors() {
        for _ in 0..MUTATIONS {
            assert_agrees(&mutator.mutate(&bytes));
        }
    }
}

#[test]
fn a_member_of_a_segment_whose_digest_does_not_cover_its_body_is_refused() {
    let bytes = two_command_segment();
    // The last 32 payload bytes are the stored digest; the CRC is recomputed
    // so only the digest can refuse.
    let mut forged = bytes.clone();
    let last = forged.len() - 1;
    forged[last] ^= 1;
    let crc = riffdb_proto::envelope::payload_crc32c(&forged[16..]);
    forged[12..16].copy_from_slice(&crc.to_be_bytes());
    assert!(decode_command_segment_v1(&forged).is_err());
    for ordinal in 0..3 {
        assert!(decode_command_segment_member_v1(&forged, ordinal).is_err());
    }
}

/// Re-seals a mutated body: its digest and the envelope checksum are
/// recomputed, so only the walk and the member's own decode can refuse.
fn reseal(original: &[u8], mutator: &mut Mutator) -> Option<Vec<u8>> {
    let payload = original.get(16..)?;
    // The canonical outer form: 0x0a, body length varint, body, 0x12 0x20, digest.
    let mut cursor = payload.get(1..)?;
    let body_len = usize::try_from(prost::encoding::decode_varint(&mut cursor).ok()?).ok()?;
    let body_start = payload.len() - cursor.len();
    let mut body = payload.get(body_start..body_start + body_len)?.to_vec();
    for _ in 0..=mutator.below(2) {
        let at = mutator.below(body.len());
        body[at] ^= 1 << mutator.below(8);
    }
    let digest = super::command_segment::component_digest(
        super::command_segment::SEGMENT_DIGEST_LABEL,
        &body,
    );
    let mut sealed = original[..16 + body_start].to_vec();
    sealed.extend_from_slice(&body);
    sealed.extend_from_slice(&[0x12, 0x20]);
    sealed.extend_from_slice(digest.as_bytes());
    let crc = riffdb_proto::envelope::payload_crc32c(&sealed[16..]);
    sealed[12..16].copy_from_slice(&crc.to_be_bytes());
    Some(sealed)
}

#[test]
fn member_decode_of_resealed_bodies_never_panics_and_agrees_where_the_full_decoder_accepts() {
    let mut mutator = Mutator(0x5eed_1015_0420_0002);
    for (name, bytes) in vectors() {
        let mut resealed = 0;
        for _ in 0..MUTATIONS {
            let Some(sealed) = reseal(&bytes, &mut mutator) else {
                continue;
            };
            resealed += 1;
            let full = decode_command_segment_v1(&sealed).map(|decoded| decoded.into_parts().0);
            for ordinal in 0..4 {
                let member = decode_command_segment_member_v1(&sealed, ordinal);
                // A resealed body proves nothing about members the walk does
                // not decode, so only agreement on accepted segments holds.
                if let (Ok(segment), Ok(lookup)) = (&full, &member) {
                    match (lookup, segment.commands().get(ordinal)) {
                        (CommandSegmentMemberLookupV1::Found(member), Some(expected)) => {
                            assert_eq!(member.command(), expected, "{name} ordinal {ordinal}");
                        }
                        (CommandSegmentMemberLookupV1::PastEnd(_), None) => {}
                        _ => panic!("{name} ordinal {ordinal}: member presence differs"),
                    }
                }
                if full.is_ok() {
                    assert!(
                        member.is_ok(),
                        "{name} ordinal {ordinal}: refused a valid segment"
                    );
                }
            }
        }
        assert!(resealed > 0, "{name}: the reseal mutator ran");
    }
}
