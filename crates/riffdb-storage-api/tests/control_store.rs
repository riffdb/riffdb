// req: CPC-002, CPC-023
//! ADR-0387 decisions 3 and 4: the closed control entry set, its frozen
//! encodings, and the apply-time designation rules.

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use riffdb_proto::control::v1 as wire;
use riffdb_storage_api::control_store::{
    CONTROL_RECORD_VERSION_V1, ControlAcknowledgementModeV1, ControlApplyOutcomeV1,
    ControlClusterIdV1, ControlClusterInitV1, ControlCodecError, ControlDesignatePrimaryV1,
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlDesignationLinkV1,
    ControlEntryPayloadV1, ControlInitialMembershipV1, ControlLogEntryV1, ControlLogIdV1,
    ControlMemberV1, ControlMembershipV1, ControlNodeIdV1, ControlRefusalV1,
    ControlReplicationPolicyV1, ControlSnapshotV1, ControlStateMachineV1, ControlStoreIdentityV1,
    ControlVoteV1, MAX_CONTROL_ENDPOINT_BYTES_V1, MAX_CONTROL_MEMBERS_V1,
    MAX_CONTROL_RECORD_BYTES_V1, MAX_CONTROL_SNAPSHOT_ID_BYTES_V1,
    MAX_CONTROL_TLS_IDENTITY_BYTES_V1, MAX_DESIGNATION_CHAIN_V1, decode_control_identity,
    decode_control_initial_membership, decode_control_log_entry, decode_control_snapshot,
    decode_control_state_machine, decode_control_vote, encode_control_identity,
    encode_control_initial_membership, encode_control_log_entry, encode_control_snapshot,
    encode_control_state_machine, encode_control_vote,
};
use riffdb_types::{DatabaseId, LeadershipEpochV1, MAX_REPLICATION_VOTERS_V1};

const FIXTURE: &str = "../../fixtures/replication/control-plane-v1.hex";

fn node(value: u64) -> ControlNodeIdV1 {
    ControlNodeIdV1::new(value).unwrap()
}

fn policy() -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: 1,
        auto_failover: true,
    }
}

fn init(base: u64) -> ControlClusterInitV1 {
    ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
        cluster_id: ControlClusterIdV1::new([0x22; 16]).unwrap(),
        epoch_base: base,
        policy: policy(),
    }
}

fn membership() -> ControlMembershipV1 {
    let member = |port: u16, hold: Option<[u8; 16]>| ControlMemberV1 {
        endpoint: format!("https://node.example.com:{port}"),
        tls_identity: format!("spiffe://example.com/riffdb/{port}"),
        registration_hold: hold,
    };
    ControlMembershipV1::new(
        vec![
            BTreeSet::from([node(1), node(2)]),
            BTreeSet::from([node(2), node(3)]),
        ],
        BTreeMap::from([
            (node(1), member(7001, Some([0x33; 16]))),
            (node(2), member(7002, None)),
            (node(3), member(7003, Some([0x44; 16]))),
            (node(4), member(7004, None)),
        ]),
    )
    .unwrap()
}

fn designation(designee: u64, epoch: u64) -> ControlDesignatePrimaryV1 {
    ControlDesignatePrimaryV1 {
        node_id: node(designee),
        epoch: LeadershipEpochV1::new(epoch).unwrap(),
        kind: ControlDesignationKindV1::Fork,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: 7,
            transaction_sequence: 900,
            history_incarnation: 3,
            history_hash: [0x55; 32],
        },
        policy: policy(),
        reports_digest: [0x66; 32],
        accepted_loss: false,
    }
}

fn entry(term: u64, index: u64, payload: ControlEntryPayloadV1) -> ControlLogEntryV1 {
    ControlLogEntryV1 {
        log_id: ControlLogIdV1 { term, index },
        payload,
    }
}

/// One canonical entry of every kind in the closed set.
fn closed_set() -> Vec<(&'static str, ControlLogEntryV1)> {
    vec![
        ("blank", entry(1, 2, ControlEntryPayloadV1::Blank)),
        (
            "cluster-init",
            entry(0, 1, ControlEntryPayloadV1::ClusterInit(init(7))),
        ),
        (
            "replication-policy",
            entry(1, 3, ControlEntryPayloadV1::ReplicationPolicy(policy())),
        ),
        (
            "membership",
            entry(1, 4, ControlEntryPayloadV1::Membership(membership())),
        ),
        (
            "designate-primary",
            entry(
                1,
                5,
                ControlEntryPayloadV1::DesignatePrimary(designation(2, 8)),
            ),
        ),
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn frozen_vote() -> ControlVoteV1 {
    ControlVoteV1 {
        term: 9,
        node_id: node(2),
        committed: true,
    }
}

fn frozen_identity() -> ControlStoreIdentityV1 {
    ControlStoreIdentityV1 {
        node_id: node(2),
        cluster_id: ControlClusterIdV1::new([0x22; 16]).unwrap(),
    }
}

fn frozen_snapshot() -> ControlSnapshotV1 {
    let state = applied_state();
    ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "control-1-5".to_owned(),
        state,
    }
}

/// A `member add` output: the seed the only voter, the joiner a learner,
/// each recorded by a canonical DNS or IP identity.
fn frozen_initial_membership() -> ControlInitialMembershipV1 {
    let member = |endpoint: &str, tls_identity: &str| ControlMemberV1 {
        endpoint: endpoint.to_owned(),
        tls_identity: tls_identity.to_owned(),
        registration_hold: None,
    };
    ControlInitialMembershipV1 {
        cluster_id: ControlClusterIdV1::new([0x22; 16]).unwrap(),
        membership: ControlMembershipV1::new(
            vec![BTreeSet::from([node(1)])],
            BTreeMap::from([
                (
                    node(1),
                    member("https://node-1.example.com:7002", "node-1.example.com"),
                ),
                (node(2), member("https://192.0.2.2:7002", "192.0.2.2")),
            ]),
        )
        .unwrap(),
    }
}

fn vectors() -> String {
    let mut lines = Vec::new();
    for (name, value) in closed_set() {
        lines.push(format!(
            "entry-{name} {}",
            hex(&encode_control_log_entry(&value).unwrap())
        ));
    }
    lines.push(format!(
        "vote {}",
        hex(&encode_control_vote(&frozen_vote()).unwrap())
    ));
    lines.push(format!(
        "identity {}",
        hex(&encode_control_identity(&frozen_identity()).unwrap())
    ));
    lines.push(format!(
        "state-machine {}",
        hex(&encode_control_state_machine(&applied_state()).unwrap())
    ));
    lines.push(format!(
        "snapshot {}",
        hex(&encode_control_snapshot(&frozen_snapshot()).unwrap())
    ));
    lines.push(format!(
        "initial-membership {}",
        hex(&encode_control_initial_membership(&frozen_initial_membership()).unwrap())
    ));
    lines.push(format!(
        "state-machine-chain {}",
        hex(&encode_control_state_machine(&chained_state()).unwrap())
    ));
    lines.join("\n") + "\n"
}

/// The applied state after a second designation: a `Continue` of the same
/// designee under local acknowledgement, so the chain holds two links with
/// different kinds and policies.
fn chained_state() -> ControlStateMachineV1 {
    let mut state = applied_state();
    assert_eq!(
        state.apply(&entry(2, 6, ControlEntryPayloadV1::Blank)),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    let local = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    };
    let second = ControlDesignatePrimaryV1 {
        kind: ControlDesignationKindV1::Continue,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: 8,
            transaction_sequence: 12,
            history_incarnation: 3,
            history_hash: [0x77; 32],
        },
        policy: local,
        ..designation(2, 9)
    };
    assert_eq!(
        state.apply(&entry(
            2,
            7,
            ControlEntryPayloadV1::DesignatePrimary(second)
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(state.designation_chain.len(), 2);
    state
}

fn unhex(encoded: &str) -> Vec<u8> {
    (0..encoded.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&encoded[at..at + 2], 16).unwrap())
        .collect()
}

fn applied_state() -> ControlStateMachineV1 {
    let mut state = ControlStateMachineV1::default();
    let mut entries = closed_set();
    entries.sort_by_key(|(_, value)| value.log_id.index);
    for (_, value) in entries {
        assert_eq!(state.apply(&value), Ok(ControlApplyOutcomeV1::Applied));
    }
    state
}

#[test]
fn control_records_match_their_frozen_fixtures() {
    let vectors = vectors();
    if let Some(output) = std::env::var_os("RIFFDB_CONTROL_PLANE_VECTOR_OUTPUT") {
        std::fs::write(output, &vectors).unwrap();
        return;
    }
    let frozen = std::fs::read_to_string(FIXTURE).expect("frozen control-plane fixture");
    assert_eq!(frozen, vectors, "a frozen control record encoding changed");
    // Every frozen record decodes back from the fixture bytes, not from a
    // fresh encoding, to exactly its value.
    let mut lines = frozen.lines();
    for (name, value) in closed_set() {
        let (label, encoded) = lines.next().unwrap().split_once(' ').unwrap();
        assert_eq!(label, format!("entry-{name}"));
        let bytes = unhex(encoded);
        assert_eq!(bytes[0], CONTROL_RECORD_VERSION_V1);
        assert_eq!(decode_control_log_entry(&bytes).unwrap(), value);
    }
    let mut next = |expected: &str| {
        let (label, encoded) = lines.next().unwrap().split_once(' ').unwrap();
        assert_eq!(label, expected);
        let bytes = unhex(encoded);
        assert_eq!(bytes[0], CONTROL_RECORD_VERSION_V1, "{expected}");
        bytes
    };
    assert_eq!(decode_control_vote(&next("vote")).unwrap(), frozen_vote());
    assert_eq!(
        decode_control_identity(&next("identity")).unwrap(),
        frozen_identity()
    );
    assert_eq!(
        decode_control_state_machine(&next("state-machine")).unwrap(),
        applied_state()
    );
    assert_eq!(
        decode_control_snapshot(&next("snapshot")).unwrap(),
        frozen_snapshot()
    );
    assert_eq!(
        decode_control_initial_membership(&next("initial-membership")).unwrap(),
        frozen_initial_membership()
    );
    assert_eq!(
        decode_control_state_machine(&next("state-machine-chain")).unwrap(),
        chained_state()
    );
    assert!(lines.next().is_none(), "no unchecked frozen vector");
}

#[test]
fn every_control_record_round_trips() {
    for (_, value) in closed_set() {
        let bytes = encode_control_log_entry(&value).unwrap();
        assert_eq!(decode_control_log_entry(&bytes).unwrap(), value);
    }
    let vote = ControlVoteV1 {
        term: 3,
        node_id: node(9),
        committed: false,
    };
    assert_eq!(
        decode_control_vote(&encode_control_vote(&vote).unwrap()).unwrap(),
        vote
    );
    let identity = ControlStoreIdentityV1 {
        node_id: node(9),
        cluster_id: ControlClusterIdV1::new([1; 16]).unwrap(),
    };
    assert_eq!(
        decode_control_identity(&encode_control_identity(&identity).unwrap()).unwrap(),
        identity
    );
    let state = applied_state();
    assert_eq!(
        decode_control_state_machine(&encode_control_state_machine(&state).unwrap()).unwrap(),
        state
    );
    let snapshot = ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "s".to_owned(),
        state,
    };
    assert_eq!(
        decode_control_snapshot(&encode_control_snapshot(&snapshot).unwrap()).unwrap(),
        snapshot
    );
}

fn framed(message: &impl Message) -> Vec<u8> {
    let mut bytes = vec![CONTROL_RECORD_VERSION_V1];
    bytes.extend(message.encode_to_vec());
    bytes
}

/// No entry kind outside the closed set decodes: an absent payload, an
/// unknown oneof member or field, an unknown version, an unspecified enum, a
/// role that disagrees with the configurations, or an application payload.
#[test]
fn no_other_control_entry_kind_decodes() {
    let blank = encode_control_log_entry(&closed_set()[0].1).unwrap();

    let no_payload = framed(&wire::ControlLogEntryV1 {
        term: 1,
        index: 1,
        payload: None,
    });
    assert_eq!(
        decode_control_log_entry(&no_payload),
        Err(ControlCodecError::Invalid)
    );

    // Field 8 would be a sixth oneof member, for example an application
    // transaction or a changelog frame; field 15 any other unknown field.
    for field in [8_u8, 15] {
        let mut unknown = blank.clone();
        unknown.extend([field << 3 | 2, 3, 0xde, 0xad, 0x01]);
        assert_eq!(
            decode_control_log_entry(&unknown),
            Err(ControlCodecError::Invalid)
        );
    }

    let mut version = blank.clone();
    version[0] = 2;
    assert_eq!(
        decode_control_log_entry(&version),
        Err(ControlCodecError::IncompatibleVersion)
    );
    assert_eq!(
        decode_control_log_entry(&[]),
        Err(ControlCodecError::Invalid)
    );

    let unspecified_policy = framed(&wire::ControlLogEntryV1 {
        term: 1,
        index: 1,
        payload: Some(wire::control_log_entry_v1::Payload::ReplicationPolicy(
            wire::ControlReplicationPolicyV1 {
                mode: 0,
                acknowledgement_count: 1,
                auto_failover: false,
            },
        )),
    });
    assert_eq!(
        decode_control_log_entry(&unspecified_policy),
        Err(ControlCodecError::Invalid)
    );

    // A learner recorded as a voter.
    let mut membership = wire::ControlLogEntryV1::decode(
        &encode_control_log_entry(&closed_set()[3].1).unwrap()[1..],
    )
    .unwrap();
    if let Some(wire::control_log_entry_v1::Payload::Membership(value)) = &mut membership.payload {
        value.members.last_mut().unwrap().role = wire::ControlMemberRoleV1::Voter.into();
    }
    assert_eq!(
        decode_control_log_entry(&framed(&membership)),
        Err(ControlCodecError::Invalid)
    );

    // An epoch of zero is no epoch.
    let mut zero = wire::ControlLogEntryV1::decode(
        &encode_control_log_entry(&closed_set()[4].1).unwrap()[1..],
    )
    .unwrap();
    if let Some(wire::control_log_entry_v1::Payload::DesignatePrimary(value)) = &mut zero.payload {
        value.epoch = 0;
    }
    assert_eq!(
        decode_control_log_entry(&framed(&zero)),
        Err(ControlCodecError::Invalid)
    );
}

fn seeded(base: u64) -> ControlStateMachineV1 {
    let mut state = ControlStateMachineV1::default();
    let one = ControlMembershipV1::new(
        vec![BTreeSet::from([node(1), node(2), node(3)])],
        [1, 2, 3]
            .into_iter()
            .map(|id| (node(id), ControlMemberV1::default()))
            .collect(),
    )
    .unwrap();
    assert_eq!(
        state.apply(&entry(0, 0, ControlEntryPayloadV1::Membership(one))),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(
        state.apply(&entry(0, 1, ControlEntryPayloadV1::ClusterInit(init(base)))),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    state
}

/// A designation's epoch is the epoch base plus the term of its own log id,
/// never the term that commits it, and a second designation in one term is
/// refused at apply, leaving the applied state unchanged.
#[test]
fn designation_epoch_comes_from_its_own_log_id_and_one_term_holds_one() {
    const BASE: u64 = 40;
    let mut state = seeded(BASE);
    assert_eq!(
        state.apply(&entry(3, 2, ControlEntryPayloadV1::Blank)),
        Ok(ControlApplyOutcomeV1::Applied)
    );

    // Appended at term 3 (committed by any later term): epoch BASE + 3 only.
    for wrong in [BASE + 2, BASE + 4] {
        let mut copy = state.clone();
        assert_eq!(
            copy.apply(&entry(
                3,
                3,
                ControlEntryPayloadV1::DesignatePrimary(designation(2, wrong))
            )),
            Ok(ControlApplyOutcomeV1::Refused(
                ControlRefusalV1::EpochMismatch
            ))
        );
        assert_eq!(copy.designation, None);
        assert_eq!(copy.refused_entries, 1);
    }
    assert_eq!(
        state.apply(&entry(
            3,
            3,
            ControlEntryPayloadV1::DesignatePrimary(designation(2, BASE + 3))
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(state.designation.unwrap().node_id, node(2));
    assert_eq!(
        state.designation_log_id,
        Some(ControlLogIdV1 { term: 3, index: 3 })
    );

    // A second designation in term 3, even of another voter at the same
    // epoch, is refused and changes nothing but the applied position.
    let before = state.clone();
    assert_eq!(
        state.apply(&entry(
            3,
            4,
            ControlEntryPayloadV1::DesignatePrimary(designation(3, BASE + 3))
        )),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::SecondDesignationInTerm
        ))
    );
    assert_eq!(state.designation, before.designation);
    assert_eq!(state.designation_log_id, before.designation_log_id);
    assert_eq!(state.refused_entries, before.refused_entries + 1);

    // An entry appended in term 3 but committed after term 5 began still
    // carries term 3: refused as a second designation of term 3.
    assert_eq!(
        state.apply(&entry(
            3,
            5,
            ControlEntryPayloadV1::DesignatePrimary(designation(3, BASE + 3))
        )),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::SecondDesignationInTerm
        ))
    );
    assert_eq!(
        state.apply(&entry(5, 6, ControlEntryPayloadV1::Blank)),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    // A later term designates afresh.
    assert_eq!(
        state.apply(&entry(
            5,
            7,
            ControlEntryPayloadV1::DesignatePrimary(designation(3, BASE + 5))
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(state.designation.unwrap().epoch.get(), BASE + 5);
    // A learner or unknown node is never designated.
    assert_eq!(
        state.apply(&entry(
            6,
            8,
            ControlEntryPayloadV1::DesignatePrimary(designation(9, BASE + 6))
        )),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::DesigneeNotVoter
        ))
    );
}

#[test]
fn apply_refuses_entries_before_initialisation_and_out_of_order() {
    let mut state = ControlStateMachineV1::default();
    assert_eq!(
        state.apply(&entry(
            1,
            0,
            ControlEntryPayloadV1::DesignatePrimary(designation(1, 2))
        )),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::NotInitialised
        ))
    );
    assert_eq!(
        state.apply(&entry(
            1,
            1,
            ControlEntryPayloadV1::ReplicationPolicy(policy())
        )),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::NotInitialised
        ))
    );
    assert_eq!(
        state.apply(&entry(1, 2, ControlEntryPayloadV1::ClusterInit(init(1)))),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(
        state.apply(&entry(1, 3, ControlEntryPayloadV1::ClusterInit(init(2)))),
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::AlreadyInitialised
        ))
    );
    assert_eq!(state.cluster_init.unwrap().epoch_base, 1);
    // A gap or a lower term is an invariant violation, never applied.
    assert!(
        state
            .apply(&entry(1, 5, ControlEntryPayloadV1::Blank))
            .is_err()
    );
    assert!(
        state
            .apply(&entry(0, 4, ControlEntryPayloadV1::Blank))
            .is_err()
    );
    assert_eq!(
        state.last_applied,
        Some(ControlLogIdV1 { term: 1, index: 3 })
    );
}

#[test]
fn an_initial_membership_names_a_cluster_and_has_voters() {
    let initial = frozen_initial_membership();
    assert_eq!(
        decode_control_initial_membership(&encode_control_initial_membership(&initial).unwrap())
            .unwrap(),
        initial
    );
    // No voter configuration: nothing to join.
    let empty = ControlInitialMembershipV1 {
        membership: ControlMembershipV1::default(),
        ..initial.clone()
    };
    assert_eq!(
        encode_control_initial_membership(&empty),
        Err(ControlCodecError::Invalid)
    );
    let mut bytes = vec![CONTROL_RECORD_VERSION_V1];
    bytes.extend(
        wire::ControlInitialMembershipV1 {
            cluster_id: vec![0x22; 16],
            membership: Some(wire::ControlMembershipV1::default()),
        }
        .encode_to_vec(),
    );
    assert_eq!(
        decode_control_initial_membership(&bytes),
        Err(ControlCodecError::Invalid)
    );
    // An unassigned cluster id and a foreign version are refused.
    let mut bytes = vec![CONTROL_RECORD_VERSION_V1];
    bytes.extend(
        wire::ControlInitialMembershipV1 {
            cluster_id: vec![0; 16],
            membership: Some(wire::ControlMembershipV1 {
                configurations: vec![wire::ControlVoterConfigurationV1 { voters: vec![1] }],
                members: vec![wire::ControlMemberV1 {
                    node_id: 1,
                    role: wire::ControlMemberRoleV1::Voter.into(),
                    ..Default::default()
                }],
            }),
        }
        .encode_to_vec(),
    );
    assert_eq!(
        decode_control_initial_membership(&bytes),
        Err(ControlCodecError::Invalid)
    );
    let mut versioned = encode_control_initial_membership(&initial).unwrap();
    versioned[0] = CONTROL_RECORD_VERSION_V1 + 1;
    assert_eq!(
        decode_control_initial_membership(&versioned),
        Err(ControlCodecError::IncompatibleVersion)
    );
}

/// ADR-0387 decision 6 (review D2): only the latest designee continues its
/// own lineage; a `Continue` naming any other voter is refused at apply and
/// changes nothing but the applied position.
#[test]
fn a_continue_by_any_node_but_the_latest_designee_is_refused() {
    const BASE: u64 = 40;
    let mut state = seeded(BASE);
    let cont = |designee: u64, epoch: u64| ControlDesignatePrimaryV1 {
        kind: ControlDesignationKindV1::Continue,
        ..designation(designee, epoch)
    };
    // The first designation may continue: there is no lineage to take over.
    assert_eq!(
        state.apply(&entry(
            3,
            2,
            ControlEntryPayloadV1::DesignatePrimary(cont(1, BASE + 3))
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    let before = state.clone();
    let outcome = state.apply(&entry(
        4,
        3,
        ControlEntryPayloadV1::DesignatePrimary(cont(2, BASE + 4)),
    ));
    assert_eq!(
        outcome,
        Ok(ControlApplyOutcomeV1::Refused(
            ControlRefusalV1::ContinueNotLatestDesignee
        ))
    );
    assert_eq!(state.designation, before.designation);
    assert_eq!(state.designation_chain, before.designation_chain);
    assert_eq!(state.refused_entries, before.refused_entries + 1);
    // A switchover target continues at a head in the latest designation's
    // epoch, its `S_handoff` (ADR-0387 decision 4, Amendment 2 item 3).
    let mut handed = state.clone();
    let mut target = cont(2, BASE + 4);
    target.anchor.leadership_epoch = BASE + 3;
    assert_eq!(
        handed.apply(&entry(
            4,
            4,
            ControlEntryPayloadV1::DesignatePrimary(target)
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(handed.designation, Some(target));
    // The latest designee continues, and any voter may fork.
    assert_eq!(
        state.apply(&entry(
            5,
            4,
            ControlEntryPayloadV1::DesignatePrimary(cont(1, BASE + 5))
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
    assert_eq!(
        state.apply(&entry(
            6,
            5,
            ControlEntryPayloadV1::DesignatePrimary(designation(2, BASE + 6))
        )),
        Ok(ControlApplyOutcomeV1::Applied)
    );
}

/// Annex 4.2 and 4.8 (review D1, D3): applied state keeps the newest
/// designations, at most `MAX_DESIGNATION_CHAIN_V1`, in epoch order with the
/// latest last; a decoded chain that is unbounded, unordered or does not end
/// at the latest designation is refused.
#[test]
fn the_designation_chain_is_bounded_ordered_and_ends_at_the_latest() {
    const BASE: u64 = 40;
    let mut state = seeded(BASE);
    let total = u64::try_from(MAX_DESIGNATION_CHAIN_V1).unwrap() + 6;
    for term in 1..=total {
        assert_eq!(
            state.apply(&entry(
                term,
                term + 1,
                ControlEntryPayloadV1::DesignatePrimary(designation(1 + term % 3, BASE + term))
            )),
            Ok(ControlApplyOutcomeV1::Applied)
        );
    }
    let chain = &state.designation_chain;
    assert_eq!(chain.len(), MAX_DESIGNATION_CHAIN_V1);
    assert_eq!(chain.first().unwrap().epoch.get(), BASE + 7);
    assert_eq!(
        chain.last().copied(),
        state.designation.as_ref().map(ControlDesignationLinkV1::of)
    );
    assert!(chain.windows(2).all(|pair| pair[0].epoch < pair[1].epoch));
    assert_eq!(
        decode_control_state_machine(&encode_control_state_machine(&state).unwrap()).unwrap(),
        state
    );

    let refused = |mutate: &dyn Fn(&mut wire::ControlStateMachineV1)| {
        let bytes = encode_control_state_machine(&state).unwrap();
        let mut message = wire::ControlStateMachineV1::decode(&bytes[1..]).unwrap();
        mutate(&mut message);
        let mut bytes = vec![CONTROL_RECORD_VERSION_V1];
        bytes.extend(message.encode_to_vec());
        decode_control_state_machine(&bytes)
    };
    // One link over the bound.
    assert_eq!(
        refused(&|message| {
            let first = message.designation_chain[0].clone();
            let mut older = first.clone();
            older.epoch -= 1;
            message.designation_chain.insert(0, older);
        }),
        Err(ControlCodecError::Invalid)
    );
    // Out of epoch order.
    assert_eq!(
        refused(&|message| message.designation_chain.swap(0, 1)),
        Err(ControlCodecError::Invalid)
    );
    // Not ending at the latest designation, or missing while one exists.
    assert_eq!(
        refused(&|message| {
            message.designation_chain.pop();
        }),
        Err(ControlCodecError::Invalid)
    );
    assert_eq!(
        refused(&|message| message.designation_chain.clear()),
        Err(ControlCodecError::Invalid)
    );
}

/// The largest state the bounds admit: a full chain of designations with
/// maximal varints, beside a joint membership of the most members, each with
/// a maximal endpoint, TLS identity and hold. It and the snapshot carrying
/// it with a maximal id encode within one control record.
#[test]
fn a_full_chain_beside_a_maximal_membership_fits_one_control_record() {
    const BASE: u64 = u64::MAX / 4;
    let mut state = seeded(BASE);
    let total = u64::try_from(MAX_DESIGNATION_CHAIN_V1).unwrap();
    for term in 1..=total {
        let mut designated = designation(1 + term % 3, BASE + term);
        designated.anchor = ControlDesignationAnchorV1 {
            leadership_epoch: u64::MAX,
            transaction_sequence: u64::MAX,
            history_incarnation: u64::MAX,
            history_hash: [0xff; 32],
        };
        designated.policy.acknowledgement_count = u32::MAX;
        assert_eq!(
            state.apply(&entry(
                term,
                term + 1,
                ControlEntryPayloadV1::DesignatePrimary(designated)
            )),
            Ok(ControlApplyOutcomeV1::Applied)
        );
    }
    assert_eq!(state.designation_chain.len(), MAX_DESIGNATION_CHAIN_V1);

    let ids = (0..MAX_CONTROL_MEMBERS_V1)
        .map(|at| node(u64::MAX - u64::try_from(at).unwrap()))
        .collect::<Vec<_>>();
    let member = ControlMemberV1 {
        endpoint: "e".repeat(MAX_CONTROL_ENDPOINT_BYTES_V1),
        tls_identity: "t".repeat(MAX_CONTROL_TLS_IDENTITY_BYTES_V1),
        registration_hold: Some([0xff; 16]),
    };
    state.membership = ControlMembershipV1::new(
        vec![
            ids[..MAX_REPLICATION_VOTERS_V1].iter().copied().collect(),
            ids[MAX_REPLICATION_VOTERS_V1..].iter().copied().collect(),
        ],
        ids.iter().map(|id| (*id, member.clone())).collect(),
    )
    .unwrap();
    state.refused_entries = u64::MAX;

    let encoded = encode_control_state_machine(&state).unwrap();
    assert!(
        encoded.len() <= MAX_CONTROL_RECORD_BYTES_V1,
        "{}",
        encoded.len()
    );
    assert_eq!(decode_control_state_machine(&encoded).unwrap(), state);
    let snapshot = ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "s".repeat(MAX_CONTROL_SNAPSHOT_ID_BYTES_V1),
        state,
    };
    let encoded = encode_control_snapshot(&snapshot).unwrap();
    assert!(
        encoded.len() <= MAX_CONTROL_RECORD_BYTES_V1,
        "{}",
        encoded.len()
    );
    assert_eq!(decode_control_snapshot(&encoded).unwrap(), snapshot);
}
