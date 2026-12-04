//! Follower receipts keep command locators exact in every published view.
// req: REP-002, REP-003, PERF-007
use super::*;
use riffdb_storage_api::*;
use riffdb_types::{
    AdministrationSequence, CapabilityId, DigestKeyId, Environment, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
};
use std::sync::Arc;

pub(crate) fn capsule(sequence: CommitSequence) -> StoredCommandCapsuleV2 {
    capsule_with_started_audit(sequence, sequence.get() * 2 - 1)
}

/// The same capsule whose started and terminal audits take administration
/// sequences `started` and `started + 1`.
pub(crate) fn capsule_with_started_audit(
    sequence: CommitSequence,
    started: u64,
) -> StoredCommandCapsuleV2 {
    let (commit, _) = command_graph_at(sequence, 1);
    let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
    partition.push_u64(1).unwrap();
    let partition = partition.finish().unwrap();
    let identity = IdempotencyIdentity::new(
        database_id(),
        Environment::new("test").unwrap(),
        TenantScope::Global,
        commit.actor().principal_id().clone(),
        commit.plan().contract_lineage().clone(),
        commit.plan().command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(
            DigestKeyId::new(1).unwrap(),
            [u8::try_from(sequence.get()).unwrap(); 32],
        ),
    );
    let claims = StoredAdmittedProvenanceClaimsV1::new(None, None, None, None).unwrap();
    let outcome = StoredOutcomeV1::new(
        identity.clone(),
        sequence,
        commit.admission_request_id(),
        commit.plan().clone(),
        commit.canonical_input_hash(),
        commit.actor().clone(),
        commit.logical_time(),
        partition,
        commit.partition_hash(),
        vec![],
        commit.declared_outcome().clone(),
        claims.clone(),
        commit.provenance_id(),
        commit.durability_mode(),
    )
    .unwrap();
    let provenance = StoredProvenanceRecordV1::new(
        commit.provenance_id(),
        sequence,
        identity,
        commit.admission_request_id(),
        commit.plan().clone(),
        commit.canonical_input_hash(),
        commit.actor().clone(),
        commit.logical_time(),
        commit.partition_hash(),
        vec![],
        commit.declared_outcome().outcome_id(),
        vec![],
        commit.outbox_event_ids().to_vec(),
        claims,
    )
    .unwrap();
    let principal = AuditPrincipalV1::new(
        commit.actor().principal_id().clone(),
        ActorKind::Human,
        CapabilityId::from_bytes(uuid_bytes(55)).unwrap(),
        std::num::NonZeroU64::MIN,
    );
    let audit = |offset, phase, link| {
        StoredServiceAuditRecordV1::from_stored_parts(
            AdministrationSequence::new(started + 1 - offset).unwrap(),
            commit.admission_request_id(),
            timestamp(42),
            ServiceOperationV1::ExecuteCommand,
            phase,
            Some(principal.clone()),
            ServiceIngressKindV1::InProcessTestComparison,
            ServiceAuditTargetsV1::empty(),
            None,
            link,
        )
        .unwrap()
    };
    let started = audit(1, ServiceAuditPhaseV1::Started, ServiceAuditLinkV1::None);
    let terminal = audit(
        0,
        ServiceAuditPhaseV1::Succeeded,
        ServiceAuditLinkV1::Command {
            commit_sequence: sequence,
            provenance_id: commit.provenance_id(),
        },
    );
    StoredCommandCapsuleV2::from_base(
        StoredCommandCapsuleV1::new(outcome, provenance, commit, started, terminal).unwrap(),
        vec![],
    )
    .unwrap()
}

pub(crate) fn segment(
    commands: Vec<StoredCommandCapsuleV2>,
    prior: Option<CommandSegmentDigestV1>,
) -> (StoredCommandSegmentV1, CanonicalStoredEnvelopeV1) {
    let manifest = crate::application::build_command_segment_manifest(
        &commands,
        commands[0].commit_sequence(),
    )
    .unwrap();
    seal_and_encode_command_segment_v1(
        StoredCommandSegmentV1::new(
            database_id(),
            1,
            prior,
            commands,
            manifest,
            CommandSegmentDigestV1::from_bytes([0; 32]),
        )
        .unwrap(),
    )
    .unwrap()
}

fn apply(ports: &RedbOperationalPorts, mut mutations: Vec<AuthoritativeMutationV3>) {
    mutations.sort_by_key(|m| (m.namespace(), m.key().to_vec()));
    let write = ports.shared.database.begin_write().unwrap();
    for mutation in &mutations {
        crate::changelog_v3_write::check_predecessor(&write, mutation).unwrap();
        crate::changelog_v3_write::apply_mutation(&write, mutation).unwrap();
    }
    write.commit().unwrap();
    ports.shared.republish_test_root().unwrap();
}

/// Every manifest member of `all` answers exactly for the commands in
/// `present`, through a freshly pinned composite view (ADR-0420 decision 4).
/// Returns the partition's route count; the page never reports corruption.
fn compare(ports: &RedbOperationalPorts, all: &StoredCommandSegmentV1, present: &[u64]) -> usize {
    let access = ports.begin_composite_read().unwrap();
    for entry in all.manifest().entries() {
        let actual = crate::command_locator_read::command_member(
            &access,
            None,
            entry.kind(),
            entry.exact_key(),
        )
        .unwrap();
        let sequence = all.commands()[usize::from(entry.command_ordinal())]
            .commit_sequence()
            .get();
        assert_eq!(actual.is_some(), present.contains(&sequence));
    }
    for command in all.commands() {
        let sequence = command.commit_sequence();
        assert_eq!(
            crate::command_locator_read::command_at(&access, None, sequence)
                .unwrap()
                .is_some(),
            present.contains(&sequence.get())
        );
    }
    let partition = all.commands()[0].base().commit().partition_hash();
    let (_, rows, more) =
        crate::transient::partition_event_route_page(&access, None, partition, None, None, 8)
            .unwrap();
    assert!(!more);
    rows.len()
}

#[test]
fn follower_segment_insert_split_and_retirement_keep_locator_answers_exact() {
    use AuthoritativeMutationV3 as M;
    use AuthoritativeNamespaceV1 as N;
    let (_path, ports) = operational("follower-segment-indexes");
    let one = capsule(CommitSequence::first());
    let two = capsule(CommitSequence::new(2).unwrap());
    let (both, encoded_both) = segment(vec![one.clone(), two.clone()], None);
    let key_one = encode_application_sequence_key(CommitSequence::first());
    let key_two = encode_application_sequence_key(CommitSequence::new(2).unwrap());
    apply(
        &ports,
        vec![M::put(N::Commits, &key_one, None, encoded_both.as_bytes()).unwrap()],
    );
    let initial_routes = compare(&ports, &both, &[1, 2]);
    let event = one.events()[0].clone();
    let event_key = crate::keys::encode_event_key(event.event_id());
    let route_key =
        crate::keys::encode_event_route_key(one.base().commit().partition_hash(), event.event_id());
    let intent =
        crate::codec::encode_outbox_intent_v1(&StoredOutboxIntentV1::new(event.clone())).unwrap();
    let route = crate::codec::encode_event_route_v1(StoredEventRouteV1::new(
        event.event_id(),
        event.event_type_id(),
        event.event_hash(),
    ))
    .unwrap();
    apply(
        &ports,
        vec![
            M::put(N::Outbox, &event_key, None, intent.as_bytes()).unwrap(),
            M::put(N::EventRoutes, &route_key, None, route.as_bytes()).unwrap(),
        ],
    );
    assert_eq!(
        compare(&ports, &both, &[1, 2]),
        initial_routes,
        "a retained route row agrees with, never duplicates, its locator"
    );
    let (first, encoded_first) = segment(vec![one], None);
    let (_, encoded_second) = segment(vec![two], Some(first.segment_digest()));
    apply(
        &ports,
        vec![
            M::replace(
                N::Commits,
                &key_one,
                encoded_both.as_bytes(),
                encoded_first.as_bytes(),
            )
            .unwrap(),
            M::put(N::Commits, &key_two, None, encoded_second.as_bytes()).unwrap(),
        ],
    );
    compare(&ports, &both, &[1, 2]);
    apply(
        &ports,
        vec![M::delete_matching(N::Commits, &key_one, encoded_first.as_bytes()).unwrap()],
    );
    compare(&ports, &both, &[2]);
    apply(
        &ports,
        vec![
            M::delete_matching(N::Outbox, &event_key, intent.as_bytes()).unwrap(),
            M::delete_matching(N::EventRoutes, &route_key, route.as_bytes()).unwrap(),
        ],
    );
    compare(&ports, &both, &[2]);

    apply(
        &ports,
        vec![M::delete_matching(N::Commits, &key_two, encoded_second.as_bytes()).unwrap()],
    );
    assert_eq!(compare(&ports, &both, &[]), 0);
}

#[test]
fn follower_event_membership_does_not_assume_manifest_lookup_entries() {
    let (_path, ports) = operational("follower-event-membership");
    let command = capsule(CommitSequence::first());
    let complete = crate::application::build_command_segment_manifest(
        std::slice::from_ref(&command),
        command.commit_sequence(),
    )
    .unwrap();
    // The codec accepts a nonempty manifest. This cache layer must derive event
    // membership exactly like rebuild, independently of any catalog proof gate.
    let partial = CommandSegmentManifestV1::new(
        complete
            .entries()
            .iter()
            .filter(|entry| {
                !matches!(
                    entry.kind(),
                    CommandDerivedIndexKindV1::EventRoute
                        | CommandDerivedIndexKindV1::PendingOutbox
                )
            })
            .cloned()
            .collect(),
    )
    .unwrap();
    let (segment, encoded) = seal_and_encode_command_segment_v1(
        StoredCommandSegmentV1::new(
            database_id(),
            1,
            None,
            vec![command],
            partial,
            CommandSegmentDigestV1::from_bytes([0; 32]),
        )
        .unwrap(),
    )
    .unwrap();
    apply(
        &ports,
        vec![
            AuthoritativeMutationV3::put(
                AuthoritativeNamespaceV1::Commits,
                &encode_application_sequence_key(CommitSequence::first()),
                None,
                encoded.as_bytes(),
            )
            .unwrap(),
        ],
    );
    compare(&ports, &segment, &[1]);
}

// req: REP-002, REP-003
#[test]
fn every_locator_read_resolves_through_the_pinned_view() {
    let (_path, ports) = operational_fixture("payload-publication-custody");
    let (segment, encoded) = segment(vec![capsule(CommitSequence::first())], None);
    ports.assert_locator_reads_resolve_the_installed_segment(Arc::new(segment), encoded.as_bytes());
}

// req: REP-002, REP-003, REC-005
#[test]
fn captured_payload_reads_its_original_row_and_refuses_a_corrupt_successor_even_when_cached() {
    let (_path, ports) = operational_fixture("payload-corrupt-successor");
    let (segment, encoded) = segment(vec![capsule(CommitSequence::first())], None);
    ports.assert_cached_payload_never_hides_successor_corruption(
        Arc::new(segment),
        encoded.as_bytes(),
    );
}

// req: REP-002
#[test]
fn a_seed_whose_bytes_differ_from_the_durable_row_is_never_served() {
    let (_path, ports) = operational("payload-foreign-seed");
    let command = capsule(CommitSequence::first());
    let (durable_segment, durable) = segment(vec![command.clone()], None);
    let (foreign_segment, foreign) = segment(
        vec![command.clone()],
        Some(CommandSegmentDigestV1::from_bytes([7; 32])),
    );
    assert_ne!(durable.as_bytes(), foreign.as_bytes());
    ports.assert_foreign_seed_is_never_served(
        Arc::new(durable_segment),
        durable.as_bytes(),
        Arc::new(foreign_segment),
        Arc::from(foreign.as_bytes()),
    );
}

// req: REP-002
#[test]
fn a_sampled_seed_that_does_not_round_trip_is_refused() {
    let sampled = crate::command_locator_read::PAYLOAD_SEED_VERIFY_EVERY;
    let command = capsule(CommitSequence::new(sampled).unwrap());
    let (published, _) = segment(vec![command.clone()], None);
    // Bytes that decode to a different segment than the writer's.
    let (_, other) = segment(
        vec![command],
        Some(CommandSegmentDigestV1::from_bytes([7; 32])),
    );
    let scope = crate::command_locator_read::next_cache_scope();
    assert_eq!(
        crate::command_locator_read::seed_payload(
            scope,
            Arc::new(published),
            Arc::from(other.as_bytes())
        )
        .unwrap_err()
        .kind(),
        StorageErrorKind::CorruptData,
        "a seed that fails its round-trip check is refused, fail-closed"
    );
}

// req: REP-002, REP-003
#[test]
fn newest_private_command_segment_keeps_non_tail_audit_records_resolvable() {
    let (_path, ports) = operational_fixture("private-command-audit-members");
    let (published, encoded) = segment(vec![capsule(CommitSequence::first())], None);
    let (staged, staged_encoded) = segment(
        vec![
            capsule(CommitSequence::new(2).unwrap()),
            capsule(CommitSequence::new(3).unwrap()),
        ],
        Some(published.segment_digest()),
    );
    ports.assert_private_epoch_resolves_every_command_audit(
        Arc::new(published),
        encoded.as_bytes(),
        Arc::new(staged),
        staged_encoded,
    );
}

/// ADR-0420 Amendment 1, follower side: a received status put replaces the
/// pending-outbox row its prior status names. When that row is missing the
/// receipt is refused as typed corruption and nothing is repaired.
// req: REP-002, STO-031
#[test]
fn a_received_status_put_without_its_prior_pending_row_is_refused() {
    use AuthoritativeMutationV3 as M;
    use AuthoritativeNamespaceV1 as N;
    let (_path, ports) = operational("follower-status-missing-pending");
    let command = capsule(CommitSequence::first());
    let (_, encoded) = segment(vec![command.clone()], None);
    let key = encode_application_sequence_key(CommitSequence::first());
    apply(
        &ports,
        vec![M::put(N::Commits, &key, None, encoded.as_bytes()).unwrap()],
    );
    let event = command.events()[0].event_id();
    let event_key = crate::keys::encode_event_key(event);
    let pending_key =
        crate::outbox_pending::encode_key(crate::outbox_pending::STATE_PENDING, &event_key);
    let read = ports.shared.database.begin_read().unwrap();
    assert!(
        read.open_table(crate::layout::OUTBOX_PENDING)
            .unwrap()
            .get(pending_key.as_slice())
            .unwrap()
            .is_some(),
        "the received segment derives its event's pending row"
    );
    drop(read);

    // Plant the defect: the derived row is gone.
    let write = ports.shared.database.begin_write().unwrap();
    write
        .open_table(crate::layout::OUTBOX_PENDING)
        .unwrap()
        .remove(pending_key.as_slice())
        .unwrap()
        .unwrap();
    write.commit().unwrap();

    let delivering = crate::codec::encode_outbox_status_v1(&StoredOutboxStatusV1::delivering(
        event,
        std::num::NonZeroU32::MIN,
        OutboxDestinationIdV1::new("fixture-destination").unwrap(),
        timestamp(1),
        timestamp(61),
    ))
    .unwrap();
    let mutation = M::put(N::OutboxStatus, &event_key, None, delivering.as_bytes()).unwrap();
    let write = ports.shared.database.begin_write().unwrap();
    crate::changelog_v3_write::check_predecessor(&write, &mutation).unwrap();
    let error = crate::changelog_v3_write::apply_mutation(&write, &mutation).unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    drop(write);

    // Nothing was repaired: no row exists in any state.
    let read = ports.shared.database.begin_read().unwrap();
    let table = read.open_table(crate::layout::OUTBOX_PENDING).unwrap();
    for state in crate::outbox_pending::STATES {
        assert!(
            table
                .get(crate::outbox_pending::encode_key(state, &event_key).as_slice())
                .unwrap()
                .is_none()
        );
    }
}
