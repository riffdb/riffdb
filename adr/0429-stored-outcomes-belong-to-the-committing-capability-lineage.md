---
adr: "0429"
title: Stored Outcomes Belong To The Committing Capability Lineage
status: accepted
tier: guarantee
date: 2026-12-05
accepted: "2026-12-05"
acceptance: 'maintainer, in session, 2026-12-05: exact text accepted as it stands at 74b94d8ac'
# Cites the ADR-0080 causation-token amendment as accepted (rowpolicy-followups); WP-1029 depends
# on that branch and on WP-1022 landing.
requires: [ADR-0427, ADR-0424, ADR-0026, ADR-0080, ADR-0005, ADR-0314, ADR-0399]
amends:
  - ADR-0424 decision 8, by releasing a stored outcome only to the committing capability's lineage instead of its principal (decision 2).
  - ADR-0026 "the full check", by adding capability lineage to the stored facts a rotated capability must match (decisions 1 and 2).
  - ADR-0314 decision 3, by passing `rotates_capability_id` on every rotate path, online and offline.
  - ADR-0080 causation-token amendment item 3, by answering a sibling capability's reaction under a held key with IdempotencyKeyReuse, a complete answer, instead of a replay (decision 4).
supersedes: []
requirements: [RAP-007, DRV-001, CTX-005]
packages: [WP-1029]
obligations:
  - id: OBL-0429-1
    package: WP-1029
    proof: a_rotated_capability_recovers_its_predecessors_outcome
    says: 'Through a real riffdbd, a capability rotated with riffdb capability rotate recovers, replays and looks up its predecessor''s pending and complete outcomes.'
  - id: OBL-0429-2
    package: WP-1029
    proof: a_sibling_capability_gets_key_reuse_for_a_held_key
    says: 'Through a real riffdbd, a sibling capability of the same principal presenting a held key, with equal and different input, pending and complete, by retry, GetOutcome and RecoverOutcome, gets IdempotencyKeyReuse with KeyHeldByAnotherCapability, nothing committed and nothing released.'
  - id: OBL-0429-3
    package: WP-1029
    proof: a_sibling_reaction_under_a_held_key_is_complete_and_acknowledged
    says: 'Through a real riffdbd and each SDK, a sibling capability that re-pulls a reacted item and reacts gets IdempotencyKeyReuse, the SDK acknowledges the item, and the reaction committed once.'
  - id: OBL-0429-4
    package: WP-1029
    proof: a_store_written_under_the_previous_writer_identity_is_refused
    says: 'A store, and a backup, written under the previous writer identity are refused before engine open with RDB-FORMAT-0101 unsupported_format, action create_new_database, and every file is unchanged.'
  - id: OBL-0429-5
    package: WP-1029
    proof: a_rotation_with_unequal_grants_or_a_second_successor_is_refused
    says: 'Through a real riffdbd, CreateCapability naming a predecessor with an unequal grant, one that already has a successor, or one revoked for a reason other than Replaced is refused InvalidArgument and creates nothing; a predecessor of another principal or tenant is refused the same way, and an expired predecessor with an equal grant is accepted.'
review_triggers:
  - A stored outcome or pending reservation is released to, or recovered by, a capability outside the committing lineage, or a different principal reads one.
  - Lineage can be set, widened or joined by anything but a rotation of the same principal and tenant with equal grants, recorded once at capability creation.
  - The sibling answer varies with the stored input, its state or the operation that asked.
---
# ADR-0429: Stored Outcomes Belong To The Committing Capability Lineage

## Context

ADR-0424 decision 8 scopes a stored outcome to its principal: any capability of that principal
that presents the key replays it. Capabilities of one principal can carry different row-policy
grants (ADR-0111 delegation narrows facts and operations), so a narrower sibling can replay an
outcome holding a row its own grant hides, which ADR-0427 decision 1 forbids. The ADR-0080
amendment already binds causation tokens to the pulling capability for the same reason. ADR-0026
lets "a rotated capability" recover, but no durable record links a rotation to its predecessor:
`riffdb capability rotate` (ADR-0314) mints a replacement and revokes the old one with
`RevocationReason::Replaced`, and the link lives only in the local inventory ledger.

## Decision

1. **Lineage.** `CreateCapability` gains an optional `rotates_capability_id`. When present, the
   named capability must exist, belong to the same principal and tenant, be active, expired, or
   revoked with `Replaced`, have no recorded successor, and have a scope, command, query, view,
   stream, row-policy and field-visibility grant equal to the new one's; otherwise the request is
   refused with `InvalidArgument`, creating nothing. The new capability record stores that
   capability's `lineage_id`, and the same transaction records the new capability as the
   predecessor's successor. A capability's *lineage* is every capability sharing its `lineage_id`;
   it is set once at creation, never changed, and never joins two lineages.
   `riffdb capability rotate` passes the rotated ID. Every capability created without
   `rotates_capability_id` starts a new lineage, its `lineage_id` its own ID.
2. **Outcome scope.** The stored outcome record and the pending admission (reservation) record
   store the committing capability's `lineage_id`. A stored outcome, pending or complete, is
   released, by retry, `GetOutcome` and `RecoverOutcome` alike, only to a capability of that
   lineage whose current facts pass ADR-0026's full check. Other principals execute fresh under
   their own policy, as today.
3. **Sibling answer.** A capability of the same principal outside the lineage that presents a held
   key is answered `IdempotencyKeyReuse` with the new diagnostic `KeyHeldByAnotherCapability`,
   whatever the input, pending or complete, and by retry, `GetOutcome` and `RecoverOutcome` alike.
   It commits nothing, reserves nothing and learns nothing else. That a key is held within the
   principal is ADR-0427 decision 5(g)'s accepted inference.
4. **Reactions.** A reaction re-pulled by a capability outside the committing lineage (ADR-0080
   amendment item 3) gets the decision 3 answer. That answer is complete: the reaction committed
   once, and the SDKs acknowledge the item rather than retrying or reporting `OutcomeUnknown`.
   A rotation successor still replays.
5. **Stored formats.** The outcome and reservation records gain `lineage_id` and the capability
   record gains `lineage_id`, its optional predecessor and its optional successor. The change
   advances the store writer identity (ADR-0399 decision 2), so a store, backup or archive written
   under an earlier identity is refused before engine open with `RDB-FORMAT-0101
   unsupported_format`, action `create_new_database`, changing no file.
6. **SPEC.** At acceptance DRV-001's sentence "`RecoverOutcome` MUST require the permission to
   invoke the command, MUST release an answer only when the stored owner, tenant, and partition
   match the caller" becomes "`RecoverOutcome` MUST require the permission to invoke the command,
   MUST release an answer only when the stored owner, tenant, partition, and capability lineage
   (ADR-0429) match the caller, MUST answer a record the key holds for another lineage of the same
   principal, whatever its input or state, as idempotency-key reuse with
   `KeyHeldByAnotherCapability`". CTX-005's "the exact prior outcome stored under its token-bound
   key for the same principal, capability, and command" (as the ADR-0080 amendment words it)
   becomes "the exact prior outcome stored under its token-bound key for the same principal,
   capability lineage, and command MAY be returned; a key held by another lineage is a complete
   idempotency-key-reuse answer".

## Options considered

1. **Principal scope (ADR-0424 decision 8 as accepted):** a narrower sibling replays a row its
   grant hides. Rejected.
2. **Capability-ID scope without lineage:** a rotation loses every uncertain outcome of its
   predecessor, breaking ADR-0026 recovery. Rejected.
3. **Re-check policy on replay:** replays would differ from the committed answer, and the masked
   outcome is computed under the committing grant. Rejected.
4. **Execute fresh for a sibling:** would commit a second effect for one idempotency key. Rejected.

## Consequences

- Rotation keeps recovery; a credential reissued with `capability create` instead of `rotate`
  cannot recover its predecessor's uncertain outcomes and gets `IdempotencyKeyReuse`.
- Operators rotate through the CLI or pass `rotates_capability_id`; the handbook says so.
- An earlier store, backup or archive is refused; the operator creates a new database.

## Standing design tests

- **Interface safety:** the only new public input is `rotates_capability_id` on the administrative
  `CreateCapability`, checked against principal, tenant and state; no application request can
  choose or widen a lineage. The change narrows what a capability can obtain.
- **Scale:** one fixed-size identifier per outcome, reservation and capability record; the check
  is one comparison on a record already read.

## Checks

WP-1029 writes OBL-0429-1 to 5 first and runs them RED under production durability
(`CoordinatorDurability::Group`) through a real riffdbd in `tests/grpc/`, with OBL-0429-3 also in
each SDK's driver conformance suite.
