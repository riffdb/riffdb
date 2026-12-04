use super::*;

fn locator(
    first: u64,
    command: u16,
    member: CommandDerivedMemberV1,
    ordinal: u16,
) -> CommandDerivedLocator {
    CommandDerivedLocator {
        segment_first: CommitSequence::new(first).unwrap(),
        command_ordinal: command,
        member_ordinal: ordinal,
        member,
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// req: TXN-042
// Frozen ADR-0420 decision 10 vectors: the value record and every kind's key.
#[test]
fn command_locator_value_and_key_encodings_are_frozen() {
    let cases = [
        (
            CommandDerivedIndexKindV1::Idempotency,
            locator(0x0102_0304_0506_0708, 3, CommandDerivedMemberV1::Command, 0),
            "010101020304050607080003010000",
            "01",
        ),
        (
            CommandDerivedIndexKindV1::Provenance,
            locator(1, 0, CommandDerivedMemberV1::Command, 0),
            "010200000000000000010000010000",
            "02",
        ),
        (
            CommandDerivedIndexKindV1::AuditSequence,
            locator(17, 15, CommandDerivedMemberV1::AuditStarted, 0),
            "01030000000000000011000f020000",
            "03",
        ),
        (
            CommandDerivedIndexKindV1::AuditRequest,
            locator(17, 15, CommandDerivedMemberV1::AuditTerminal, 0),
            "01040000000000000011000f030000",
            "04",
        ),
        (
            CommandDerivedIndexKindV1::EventRoute,
            locator(u64::MAX, 1, CommandDerivedMemberV1::Event, 0x0203),
            "0105ffffffffffffffff0001040203",
            "05",
        ),
        (
            CommandDerivedIndexKindV1::PendingOutbox,
            locator(256, 2, CommandDerivedMemberV1::Event, 7),
            "010600000000000001000002040007",
            "06",
        ),
    ];
    for (kind, locator, value, tag) in cases {
        let encoded = encode_value(kind, &locator);
        assert_eq!(encoded.len(), LOCATOR_VALUE_BYTES);
        assert_eq!(hex(&encoded), value, "{kind:?}");
        assert_eq!(decode_value(kind, &encoded).unwrap(), locator);
        let key = encode_key(kind, b"exact");
        assert_eq!(hex(&key), format!("{tag}{}", hex(b"exact")));
        assert_eq!(decode_key_kind(&key).unwrap(), kind);
    }
}

// req: TXN-042
// Every malformed value or key is typed corruption, never a decoded locator.
#[test]
fn command_locator_value_refuses_every_other_shape() {
    let kind = CommandDerivedIndexKindV1::Idempotency;
    let good = encode_value(kind, &locator(9, 0, CommandDerivedMemberV1::Command, 0));
    let corrupt = |bytes: &[u8], kind| {
        assert_eq!(
            decode_value(kind, bytes).unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
    };
    corrupt(&good[..14], kind);
    corrupt(&[good.as_slice(), &[0]].concat(), kind);
    let mut version = good;
    version[0] = 2;
    corrupt(&version, kind);
    // The value names its own kind; a row under another kind is corrupt.
    corrupt(&good, CommandDerivedIndexKindV1::Provenance);
    let mut zero_first = good;
    zero_first[2..10].copy_from_slice(&0_u64.to_be_bytes());
    corrupt(&zero_first, kind);
    let mut member = good;
    member[12] = 4;
    corrupt(&member, kind);
    let mut ordinal = good;
    ordinal[14] = 1;
    corrupt(&ordinal, kind);
    for key in [&[][..], &[1][..], &[0, 1][..], &[7, 1][..]] {
        assert_eq!(
            decode_key_kind(key).unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
    }
}

// req: TXN-042
// The canonical segment fixture derives one row per manifest entry.
#[test]
fn a_canonical_segment_derives_one_row_per_manifest_entry() {
    let bytes = fixture_commit_value();
    let rows = commits_value_rows(&bytes).unwrap().unwrap();
    let segment = crate::history_stub::decode_segment_value(&bytes)
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rows.len(), segment.manifest().entries().len());
    assert_eq!(rows, manifest_rows(&segment));
}
