---
adr: "0430"
title: Sagas Belong To The Starting Capability Lineage
status: accepted
tier: guarantee
date: 2026-12-06
accepted: "2026-12-07"
acceptance: 'maintainer, in session, 2026-12-07: exact text accepted as it stands at 4f1b0aaa8'
requires: [ADR-0334, ADR-0374, ADR-0377, ADR-0378, ADR-0381, ADR-0409, ADR-0427, ADR-0429, ADR-0005, ADR-0026, ADR-0399]
amends:
  - ADR-0334, by scoping saga admission to the starting principal and environment, comparing input equality with only the declared saga_id field exempted, and binding saga visibility and replay to the starting capability lineage (decisions 1 to 4).
  - ADR-0374 decision 7, by admitting another principal's start_saga under the same caller key independently instead of answering AuthorizationDenied, while keeping starter admission identity immutable across unscoped resume_saga (decisions 1 and 2).
  - ADR-0377 decision 5, ADR-0378 decision 9, ADR-0381 decisions 8 and 9, and ADR-0409 Amendment 1 item 2, by restricting non-orchestrator saga visibility, cancel_saga and resume_saga to the starting capability lineage, enforcing pre-lookup unscoped ExecuteSaga authority on AbandonSaga, and answering NotFound for any non-visible instance before checking saga_name or state (decision 4).
  - ADR-0381 decision 11, by adding starter_principal_id and starter_lineage_id to StoredSagaInstanceV2 within ADR-0429's writer-identity advance (decisions 1 and 5).
  - ADR-0427 decisions 2 and 5(a), (g), by counting non-visible sagas as hidden from C, saga_id UUID occupancy on start_saga under 5(a), and caller saga-key occupancy within a principal under 5(g) (decisions 3 and 4).
supersedes: []
requirements: [OUT-001, OUT-002, RAP-007, WF-005, SGC-009]
packages: [WP-1032]
# Each obligation below is declared by WP-1032 when its proof lands, as ADR-0429 does.
obligations:
  - id: OBL-0430-1
    package: WP-1032
    proof: two_principals_sharing_a_saga_key_admit_independently
    says: >-
      Through a real riffdbd, two principals in one tenant starting the same saga with the same caller key admit independent sagas under their own policies, and unscoped cross-principal resume_saga preserves the starter's admission key across restart.
  - id: OBL-0430-2
    package: WP-1032
    proof: saga_replay_exempts_only_the_declared_saga_id_field
    says: >-
      Through a real riffdbd, retrying start_saga with a fresh saga_id replays when only saga_plan.saga_id_field() changes and answers IdempotencyKeyReuse when any business UUID field that equalled the first saga_id changes to the second.
  - id: OBL-0430-3
    package: WP-1032
    proof: a_rotated_capability_replays_and_controls_its_predecessors_saga
    says: >-
      Through a real riffdbd, a capability rotated with rotates_capability_id replays start_saga and reads, awaits, cancels and resumes its predecessor's saga.
  - id: OBL-0430-4
    package: WP-1032
    proof: a_sibling_capability_gets_key_reuse_on_start_and_not_found_by_id
    says: >-
      Through a real riffdbd, a sibling capability of the same principal outside starter_lineage_id gets IdempotencyKeyReuse with KeyHeldByAnotherCapability on start_saga whatever the input or state, and gets NotFound on get_saga, await_saga, cancel_saga and resume_saga.
  - id: OBL-0430-5
    package: WP-1032
    proof: invisible_sagas_answer_not_found_and_role_refusals_precede_lookup
    says: >-
      Through a real riffdbd, a scoped caller addressing another principal's or another saga's invisible saga_id gets NotFound, while a caller lacking ExecuteSaga for the named saga or unscoped AbandonSaga authority gets AuthorizationDenied whether saga_id exists or not.
review_triggers:
  - Saga admission omits starter_principal_id or environment, or mutates starter_principal_id or starter_lineage_id after admission.
  - Saga replay input comparison exempts any field other than saga_plan.saga_id_field().
  - A saga view, replay, cancel or resume is released to a capability outside starter_lineage_id other than an unscoped full-role orchestrator, or a non-visible saga on get_saga, await_saga, cancel_saga, resume_saga or AbandonSaga answers AuthorizationDenied or InvalidInput instead of NotFound.
---
# ADR-0430: Sagas Belong To The Starting Capability Lineage

## Context

`SagaAdmissionIndexKey` in `riffdb-storage-redb` omits `principal_id` and `environment`, and
ADR-0374 decision 7 answers `start_saga` replay by a non-owner with `AuthorizationDenied`. Two
principals in one tenant sharing a caller saga key therefore collide instead of admitting
independently (OUT-001, OUT-002, ADR-0005), leaking cross-principal key occupancy against ADR-0427
decision 1. Separately, `saga_inputs_match_for_idempotent_replay` exempts every field whose value
equals `saga_id` rather than only `saga_plan.saga_id_field()`, so a retry that alters a business
UUID field equal to `saga_id` replays instead of answering `IdempotencyKeyReuse`.

Roles carrying a row-policy grant can execute sagas (`ExecuteSaga`), so scoping a saga only to its
principal leaves the sibling-capability leak ADR-0429 closed for stored outcomes: a narrower
sibling capability of the same principal can replay `start_saga` or call `get_saga`, `await_saga`,
`cancel_saga` or `resume_saga` and read hidden-row data in `terminal_outcome` and `step_ledger`. In
addition, cross-principal unscoped `resume_saga` overwrites `retained_authority.principal_id`, and
by-identity calls answer `AuthorizationDenied` when an invisible instance exists versus `NotFound`
when it is absent.

## Decision

1. **Immutable starter identity.** Each stored saga instance records `starter_principal_id` and
   `starter_lineage_id` (ADR-0429 decision 1) once at admission and never mutates them across
   compare-and-swap transitions, pending-step drops or journal frame replay. When an unscoped
   full-role orchestrator replaces `retained_authority` on a `BlockedAuthority` saga (ADR-0374
   decision 7), `starter_principal_id` and `starter_lineage_id` remain the starter's.
2. **Admission key and replay.** Saga admission identity is `(database_id, environment,
   tenant_scope, starter_principal_id, contract_lineage, saga_name, caller_idempotency_key)`
   (ADR-0005). Another principal sharing a caller key admits a fresh saga under its own policy,
   amending ADR-0374 decision 7. Within `starter_principal_id`, a capability in
   `starter_lineage_id` whose reloaded current facts pass live `ExecuteSaga(contract_lineage,
   saga_name)` authorization (ADR-0026's second safe point for sagas) replays when
   `saga_plan_hash` and canonical input match—where input equality compares every field
   byte-for-byte except `saga_plan.saga_id_field()`, which matches the respective `saga_id`—and
   answers `IdempotencyKeyReuse` when input or plan differs.
3. **Sibling answer on `start_saga`.** A capability of `starter_principal_id` outside
   `starter_lineage_id` presenting a held caller key is answered `IdempotencyKeyReuse` with
   `KeyHeldByAnotherCapability` (ADR-0429 decision 3), whatever the input or saga state, committing
   nothing and releasing nothing (ADR-0427 decision 5(g)). Colliding on an occupied `saga_id` UUID
   under an unheld caller key continues to answer plain `IdempotencyKeyReuse`—without
   `KeyHeldByAnotherCapability` or releasing the stored instance—whoever holds that `saga_id`
   (ADR-0427 decision 5(a)).
4. **Visibility and pre-lookup authorization by identity.** Before reading `saga_id`, named
   `get_saga`, `await_saga`, `cancel_saga` and `resume_saga` authorize live `ExecuteSaga` for the
   named saga, unnamed `__saga_<op>__` forms authorize live `ExecuteSaga` on at least one
   serving-window saga (refusing `AuthorizationDenied` when none exists or none is permitted), and
   `AbandonSaga` authorizes live unscoped orchestrator authority (`PartitionScope::All`, no row
   policy, and `ExecuteSaga` on at least one serving-window saga; SGC-009). On `get_saga`,
   `await_saga`, `cancel_saga` and `resume_saga`, a stored instance is visible to caller `C` only
   when `C` matches its `database_id`, `environment` and `tenant_scope` and either `C` belongs to
   `(starter_principal_id, starter_lineage_id)` or `C` is an unscoped full-role orchestrator
   holding `ExecuteSaga` on `instance.saga_name()`; on `AbandonSaga`, only that unscoped
   orchestrator clause makes the instance visible. Any non-visible instance answers `NotFound`
   (ADR-0409 decision 4) before checking `saga_name` or state, amending ADR-0377 decision 5,
   ADR-0378 decision 9, ADR-0381 decisions 8 and 9, and ADR-0409 Amendment 1 item 2. Once visible,
   the service reloads `C`'s current capability and requires live `ExecuteSaga(contract_lineage,
   instance.saga_name())` (refusing `AuthorizationDenied` if revoked or expired), then checks
   `saga_name` and state; on `resume_saga`, ADR-0374 decision 7 and ADR-0377 decision 5 continue
   to refuse authority widening with `AuthorizationDenied`.
5. **Stored format.** `StoredSagaInstanceV2` gains `starter_principal_id` and `starter_lineage_id`
   within ADR-0429 decision 5's pre-1.0 store writer-identity advance (ADR-0399 decision 2), with
   compatibility fixtures regenerated accordingly.

## Options considered

1. **Principal-only saga scope:** fixes cross-principal collisions, but lets a narrower sibling
   capability read hidden-row outcomes via `start_saga` replay or `get_saga` and fails ADR-0428's
   noninterference gate. Rejected.
2. **Derive starter identity from `retained_authority`:** cross-principal unscoped `resume_saga`
   overwrites `retained_authority.principal_id`, orphaning or shifting the starter's admission key.
   Rejected.
3. **Answer `AuthorizationDenied` on non-visible `saga_id`:** leaks whether another principal or
   sibling capability created `saga_id`, contradicting ADR-0409 decision 4 and ADR-0427 decision 1.
   Rejected.

## Consequences

- Two principals sharing a caller saga key admit independently, and a rotated capability continues
  to replay, read, cancel and resume its predecessor's sagas.
- A reissued non-rotated capability gets `IdempotencyKeyReuse` on `start_saga` and `NotFound` by
  identity; operators renew saga credentials via `riffdb capability rotate`.
- Saga compatibility fixtures regenerate alongside ADR-0429's writer-identity advance.

## Standing design tests

- **Interface safety:** no new public request field, option or wire hint is added; role refusals
  run before storage reads, and non-visible instances are indistinguishable from absent ones.
- **Scale:** two fixed-bound identifiers per stored saga row and two fields in the per-partition
  in-memory admission key; input comparison remains one linear pass over canonical fields.

## Checks

WP-1032 writes OBL-0430-1 to 5 first and runs them RED under production durability
(`CoordinatorDurability::Group`) through a real `riffdbd` in `tests/grpc/` and `tests/service/`,
and `WP-1028`'s differential noninterference gate (ADR-0428 decision 7) exercises all five saga
operations across sibling capabilities and principals.
