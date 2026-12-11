---
adr: "0431"
title: Role Bound Credentials Rotate Within Their Lineage
status: accepted
tier: surface
date: 2026-12-10
accepted: "2026-12-10"
acceptance: 'maintainer, in session, 2026-12-10: "i accept", exact text as proposed in session; Amendment 1 and the OBL-0431-3 and OBL-0431-4 corrections accepted in session, 2026-12-11 ("i accept")'
requires: [ADR-0429, ADR-0430, ADR-0314, ADR-0056, ADR-0340]
amends:
  - ADR-0056 role binding, by adding `--rotates <CAPABILITY_UUIDV7>` to `riffdb role bind` (decision 1).
  - ADR-0340 in-place role credential rotation, by keeping the lineage of a deployment's credential replacement when the role is unchanged (decision 6).
supersedes: []
requirements: []
packages: [WP-1037]
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations:
  - id: OBL-0431-1
    package: WP-1037
    proof: a_role_bound_rotation_recovers_its_predecessors_outcome
    says: 'Through a real riffdbd, a credential issued by riffdb role bind --rotates for a role-bound predecessor, after riffdb role revoke --reason replaced, replays the predecessor''s complete command outcome with the original commit sequence, while a credential from riffdb role bind without --rotates for the same principal gets IdempotencyKeyReuse with KeyHeldByAnotherCapability.'
  - id: OBL-0431-2
    package: WP-1037
    proof: a_role_bound_rotation_with_an_unequal_grant_is_refused
    says: 'Through a real riffdbd, riffdb role bind --rotates naming a predecessor of another role, other principal facts or another principal exits with the InvalidArgument CLI error, writes no credential file, and creates no capability; the predecessor stays active without a successor.'
  - id: OBL-0431-3
    package: WP-1037
    proof: scripts/check-ticketdesk-lifecycle-preparation
    says: 'The TicketDesk lifecycle capability-rotation smoke rotates its role-bound application credential with riffdb role bind --rotates, and the revoked predecessor is refused for reads and commands while the successor replays.'
  - id: OBL-0431-4
    package: WP-1037
    proof: a_deployment_credential_replacement_keeps_the_lineage_of_an_unchanged_role
    says: 'Through a real riffdbd, riffdb application deploy --provision-role --replace-role-credential with an unchanged locked role mints a successor that replays the predecessor''s complete outcome; after a role change the successor gets IdempotencyKeyReuse with KeyHeldByAnotherCapability; a refused rotation fails the deployment with the predecessor active and the retained deployment state unchanged; after a lost successor secret the retry rotates the revoked successor and replays the predecessor''s outcome (Amendment 1).'
review_triggers:
  - riffdb role bind without --rotates sets rotates_capability_id, or any bind path joins an existing lineage.
  - riffdb role bind --rotates writes a credential file or leaves a capability when CreateCapability is refused.
  - riffdb role bind --rotates revokes, expires or otherwise changes the predecessor.
  - A deployment credential replacement sends rotates_capability_id for a changed role identity, or omits it for an equal one, or falls back to a new lineage after a refused rotation.
---
# ADR-0431: Role Bound Credentials Rotate Within Their Lineage

## Context

ADR-0429 releases a stored outcome only to the committing capability's lineage, and ADR-0430
does the same for sagas. Only `CreateCapability` with `rotates_capability_id` joins a lineage,
and its consequence says operators rotate through the CLI. `riffdb role bind` is how operators
issue application credentials. It compiles the role's grant from the application manifest and
always sends `rotates_capability_id: None`. `riffdb capability rotate` cannot rotate the result
online either: it reads the predecessor's grant from a local inventory that `role bind` never
writes, from a `--request` file the operator would have to copy out of the compiler, or from a
quiescent database. A role-bound application credential therefore has no rotation that keeps its
in-flight outcomes or sagas. The handbook's successor, prove, switch, revoke sequence silently
loses them, and the TicketDesk lifecycle smoke fails on main for this reason. A deployment's
`--replace-role-credential` (ADR-0340) mints its successor the same way, so renewing an expired
application credential loses them too.

Writing an inventory entry from `role bind` was rejected: it stores a second copy of a compiled
grant that goes stale when the manifest changes, and it exists only on the binding machine.

## Decision

1. `riffdb role bind` gains `--rotates <CAPABILITY_UUIDV7>`. With it, the CLI compiles the grant
   from the same manifest, role, tenant and `--principal-facts` inputs as without it, and sends
   `CreateCapability` with `rotates_capability_id` set to that ID. The server applies ADR-0429
   decision 1 unchanged. The CLI does not check grant equality itself.
2. A refused rotation exits with the CLI's `InvalidArgument` error for `RoleBind`, writes no
   credential file and creates no capability. A malformed or non-UUIDv7 `--rotates` value, or
   one equal to `--capability-id`, is refused locally as invalid input before any request.
3. `--rotates` never revokes the predecessor. The operator follows the handbook sequence
   (successor, prove, switch, revoke) and finishes with
   `riffdb role revoke <predecessor> --reason replaced`. No `--revoke-old` is added.
4. Without `--rotates`, `role bind` is unchanged and starts a new lineage. A first binding by
   `riffdb application deploy --provision-role`, `riffdb push --provision-role` or
   `riffdb application bind-dev-role` is unchanged.
5. The handbook's role-binding section (`docs/getting-started/APPLICATION-MANIFEST.md`), the
   credential-rotation sections of `docs/operations/HELM-OPERATIONS.md` and
   `docs/operations/PRODUCTION-DEPLOYMENT.md`, and the generated `docs/reference/CLI.md` say that
   a role-bound credential rotates with `role bind --rotates` or decision 6, and that a credential
   issued any other way cannot recover its predecessor's outcomes or sagas.
6. A deployment's credential replacement (`--replace-role-credential`, alias
   `--replace-expired-credential`) sends `rotates_capability_id` naming the retained predecessor
   when the retained role identity equals the locked role's identity. Deployment binds the
   compiled role to the fixed principal `app:<application>` without principal facts, and the role
   identity hashes every input of the grant, so equal identities give equal grants; the server's
   ADR-0429 check still decides. When the identities differ, or the retained identity is absent,
   the successor starts a new lineage, as ADR-0429 requires for an unequal grant. A refused
   rotation fails the deployment with the predecessor unchanged and its retained state intact;
   it never falls back to a new lineage. A predecessor revoked for a reason other than `Replaced`
   is replaced with `role bind` without `--rotates`.

### Amendment 1 — Retry after a lost successor secret

When decision 6 created the successor but its credential was not retained, ADR-0340's
replacement revokes that successor with `Replaced` and asks for a retry. The predecessor now has
a recorded successor, so a retry naming it would be refused for ever. The deployment state
therefore retains the revoked successor's ID, and the retry sends `rotates_capability_id` naming
it instead. ADR-0429 decision 1 accepts it: it is revoked with `Replaced`, has no successor, and
has the predecessor's principal, tenant and grant, so the lineage continues. The ID is written
only while such a retry is pending and is cleared when a replacement completes; a refused retry
leaves it, like the rest of the retained state, unchanged.

## Standing design tests

- **Interface safety:** the new input is an operator-only flag on an administrative command. It
  can only name a predecessor that the server checks for the same principal, tenant, state and an
  equal grant, so it cannot widen a grant, join two lineages or reach another principal's
  outcomes. No application or agent surface gains an input.
- **Scale:** one fixed-size identifier per bind request; the server check is ADR-0429's.

## Checks

- `a_role_bound_rotation_recovers_its_predecessors_outcome` and
  `a_role_bound_rotation_with_an_unequal_grant_is_refused` through a real `riffdbd`.
- `a_deployment_credential_replacement_keeps_the_lineage_of_an_unchanged_role` through a real
  `riffdbd`.
- `./scripts/check-ticketdesk-lifecycle-preparation` through `scripts/ticketdesk-lifecycle-smoke`.
- `./scripts/check-generated` for the CLI reference and generated adapters.
