# Compiled row policies

RiffDB row policies are closed contract programs attached symbolically to
application roles. They are intended to make a forgotten application-side row
check impossible: a request carries ordinary operation values only, while the
compiler and authorization path own the exact policy proof.

The row-policy compiler and runtime freeze authoring, IR, identities, and capability-fact delegation, and
apply the shared pure evaluator across authoritative, projected,
search, live, event, contextual, workflow, scheduler, and bulk safe points. It
denies missing rules, facts, rows, and exact relationship evidence; evaluates read/create/delete
against the required row; evaluates update against both transaction-current and
successor state; and issues a move-only proof bound to the exact capability
revision and row hashes. The same evaluator filters rows before limits and
aggregates, and its final-safe-point recheck rejects capability or row drift.

Boolean constants, fields and declared principal facts can be used directly as
predicates or under logical operators. The evaluator's former
incorrect denial of these compiled policies is fixed; after upgrade, `allow create when
true` can allow creation subject to every existing authority check. Required
relationship evidence is checked even when another Boolean branch is true. See
[contract authoring](../contracts/AUTHORING.md#boolean-row-policies).

A missing or mistyped value is answered by where it comes from:

- **A principal fact** the capability does not carry, or carries with the
  wrong type, is a policy decision. The row is denied: a read omits it, as if
  it were absent, and a command answers `AuthorizationDenied`.
- **An optional field absent because the row's writer schema predates it**
  reads as `null` uniformly across every surface — query, columnar and
  projected reads, row-policy evaluation, event payloads, application export,
  commit transitions, exact text, and the command runtime — through one shared
  absent-field normaliser backed by catalog lineage proofs. Only a field still
  absent after normalisation is treated as a plan defect.
- **A row field or plan value** that does not fit the compiled policy is a
  defect, not a decision. This covers a value of the wrong type, a relationship
  plan that cannot derive its lookups, or a required field still absent after
  absent-field normalisation. Such a row is never released nor counted as
  denied: the request fails with `InternalDefect` (carrying a caller-safe
  incident ID) on every path — query, projected or search read, live watch,
  event pull, replay, contextual hydration, principal-filtered export, and
  command. The database stays `Ready`, and repeated policy or plan defects
  never exhaust a process-wide readiness budget. Only authoritative storage
  corruption (a corrupt stored record, a hash-chain or before-image mismatch,
  a dangling authoritative reference, a storage-engine error on the
  authoritative file, or incident-ID exhaustion) fails database readiness with
  a typed `StorageCorruption` cause; when a single request encounters both
  authoritative corruption and a policy defect, corruption takes precedence.
- **The capability's row-policy authority** may name a policy the contract
  does not declare, or not resolve against the contract for another reason.
  Every read and command path answers `InternalDefect` with an incident ID and
  keeps the database `Ready`, because storage is not in doubt.
- **No read binding** for a protected entity the read needs is a missing
  permission. Every read path answers `AuthorizationDenied`.

Protected operations remain unavailable from the ordinary unbound role grant.
Capability Record V4 persists the exact application role, canonical principal
facts, selected policy per protected entity, and closed operation classes.
Trusted role provisioning type-checks the complete fact set before returning
otherwise-withheld permissions in that V4 grant.

Authoritative named and ad hoc RiffQL reads now consume that V4 authority in
the query-executor-owned snapshot over API-neutral storage readers. Point reads
become indistinguishable absence when
denied; dependent reads filter before cardinality and hydration; index scans
filter each authoritative candidate before it can consume the visible page
limit or cursor; and operational aggregates see only the resulting authorized
rows. The service resolves the selected policy against the exact active bundle
and reauthorizes the capability immediately before response release. A missing
binding, stale policy name, wrong operation class, invalid relationship plan,
or adapter without the policy-aware execution port fails closed.

Compiled commands now carry the same move-only V4 authority through admission
and deterministic evaluation. Before sequence assignment, the authoritative
write transaction reloads the exact capability revision and every bounded,
compiler-derived relationship lookup. Create checks the proposed row, update
checks both transaction-current and successor rows, and delete checks the
transaction-current row. Any stale capability, missing relationship evidence,
or denied transition rolls back without mutation and returns only the ordinary
authorization-denied class.

### What a command may observe

A command also cannot read a protected row its policy hides, whether or not it
writes that row. Before evaluation, every existing protected row a command
binds is checked by its binding's operation: a `read` binding by `read`;
`mutate`, `init_or_mutate`, and `observe_or_initialize` by `update`; `delete`
by `delete`; and a root read that the plan uses by `read`. The answer for a row
that fails the check is:

- `read`, `mutate`, or `delete` binding: the row is treated as absent. The
  command takes the binding's `else` outcome exactly as for a missing key, so no
  later requirement, expression, event, execution failure, or outcome sees the
  row. A `require ... else OutOfStock { available: item.available }` after a
  hidden `mutate` returns the binding's `else` outcome, not `OutOfStock`.
  The check runs while the row is read, so the row also counts against the
  command's read limits exactly as a missing key does. A large hidden row
  never turns the answer into `ResourceLimit`, and a hidden `delete` binding's
  delete check reads none of the row's children.
- `mutate` or `delete` of a row the principal may still `read`: the command is
  refused with `AuthorizationDenied`, since the row's existence is already
  visible to that principal.
- `init_or_mutate`, `observe_or_initialize`, or a root read: the command is
  refused with `AuthorizationDenied`, and nothing is persisted. These bindings
  have no `else` outcome to take.

The absence outcome is persisted and replayed like any other outcome. A retry
by the same principal under the same idempotency key replays it. Another
principal reusing the key runs the command fresh under its own policy and never
receives the first principal's outcome.

A command whose plan binds a protected entity is refused with
`AuthorizationDenied` before any row is read unless the capability's row-policy
grant names that entity's policy with every operation the bindings need. This
includes a capability with no row-policy grant at all. A present, hidden, or
missing row therefore gets the same refusal.

Inside the write transaction the verifier rechecks every decision against the
current capability record and relationship rows. If a decision has changed
since evaluation, for example because a relationship row granting access was
written in between, the command rolls back and runs again under the ordinary
bounded retry. The answer always matches visibility at commit. Read-only
commands read the rows, the stored capability record, and the relationship rows
in one read view and apply the same rules before they return.

Two other reads follow the same charge. A `create` binding over an occupied
key never reads the existing row's fields, protected or not: it is counted as a
missing key, and the binding takes its duplicate outcome whatever the row's
size. When a command deletes a parent whose `cascade` reaches protected
children, each child is checked by `read`. A child the principal may not read
is still deleted with the parent, but neither it nor the cascade's discovery
of it counts against the command's read-state size. Against the count limits
(read targets, read dependencies, entity mutations, index deltas and index
work) every cascade counts at its declared maximum plus one children, whether
or not the parent has any, so padding the visible reads or writes up to a
limit cannot reveal a hidden child. A delete past a count limit answers
`ResourceLimit` even with no children. A hidden child's stored image is not
counted against the command's write limits either, nor is its key or read
dependency: the evaluated-command size, the write-set size and the
staged-write size. Against those sizes every cascade instead counts its
declared maximum plus one deletes, each at the largest key, read dependency,
index entries and vector evidence its child entity can have, whether or not
the parent has any children. A delete records
only keys, never the deleted image, so this covers what the hidden children
write. A delete whose visible writes plus that reserve pass a write limit
answers `ResourceLimit` with nothing written, whatever the hidden children
hold. The same reserve counts each child's vector evidence against the
command's target limit. Hidden children stay bounded by the cascade's
declared maximum, their images by that maximum times the child's largest row,
and the contract's graph bound. The refusal over the declared maximum counts
hidden children, so a caller who can create and delete visible children can
learn a hidden count up to that maximum. A hidden child the principal may not
delete also takes the cascade's declared refusal, never `AuthorizationDenied`,
so the refusal can also show that such a child exists; a visible child it may
not delete is still refused with `AuthorizationDenied`. Both are occupancy
inferences from the cascade refusal. The caller never learns which children
are hidden, their fields, their versions or their size.

Commands may still learn that a key is occupied: from a `create` binding's
duplicate outcome, an initialized binding's refusal, a unique conflict, a
delete-restrict outcome, or a cascade refusal. No command returns a hidden
row's field values or version, and no command reveals a count of hidden rows
beyond what a cascade refusal at its declared maximum shows.

Live named queries execute their initial snapshot and every subsequent
re-evaluation through the same policy-aware RiffQL path. Protected watches
conservatively re-evaluate after any commit in the routed partition, including
ACL-only relationship changes, so a narrowing emits removals or a reset before
the next value is delivered. Capability changes close the watch instead of
reusing its prior authority.

Contextual hydration has a policy-aware grouped-query path that executes every
declared hydration for one work item inside one shared authoritative snapshot.
The service derives the protected entity union only from exact deployed
reactive and query modules, resolves it against current V4 authority, and
reauthorizes before cursor publication, hydration, and release. The trigger
event is independently checked through its compiler-owned current-row anchor
before it can be leased. Acknowledgement and negative acknowledgement repeat
that event check in the same authoritative transaction as consumer mutation.

Contextual reaction helpers validate the sealed causation token and exact live
lease, then repeat current capability, trigger-row, relationship, and event
policy evaluation in one storage safe point before invoking the ordinary
compiled-command service. They cannot submit an evaluated mutation or bypass
the transaction-current command verifier; a denied event, current row, or
successor row commits nothing. Old events without an anchor remain hidden.

Native projected queries now derive the complete candidate-key set from one
organization partition and one immutable projection snapshot. The configured
authoritative adapter reloads every current row and bounded indexed
relationship observation in one read snapshot, evaluates the same V4 policy,
and returns a move-only admission proof bound to the entity and exact candidate
set. The columnar engine verifies that proof and excludes denied rows before
request predicates, scan charging, limits, grouping, aggregates, or ranking.
The operation refuses a candidate set above the fixed 100,000-row admission
ceiling; it never post-filters or returns a partial aggregate.

Event projections have no such admission provider. An event projection
aggregates every retained source event, including events with no
`policy_anchor` and events whose anchored row is gone, which no current row
governs. A row-policy caller is therefore refused every event projection with
`AuthorizationDenied`, through a named `source projected` query or the raw
`QueryProjection` RPC, whether or not the source event is anchored. Callers
without row policy read event projections unchanged.

Event replay/tail, durable streams, contextual trigger delivery and reactions,
consumer status, protected opaque seek, and acknowledgement now consume the
same current anchor authority. Filtering occurs before visible limits, leases,
hydration, cursor release, and reaction command admission. Protected replay
returns a typed `bounded_progress` result after at most 1,024 physical
candidates so hidden history cannot force unbounded work or disclose its
cardinality. Cursors bind capability revision and application-role policy
identity. The untargeted global reactive-wakeup resource remains denied for V4
credentials because it has no subscription identity with which to suppress
hidden commit timing. Capabilities carrying a row-policy grant are also refused
`SubscribeCommits`, `ListPendingOutboxDeliveries`, and `Stats` on gRPC and MCP
alike (in addition to `GetEntity`, `ScanIndex`, `QueryProjection`, `GetCommit`,
`ScanCommits`, `TraceProvenance`, and `GetReactiveWakeup`), because those
operations bypass row-policy evaluation or count and name commits and
deliveries across hidden rows.

Export additionally requires a distinct current Capability V5 grant; V4 row
policy alone never implies it. Event policy is never guessed from payload field
names. An event without the compiler-owned source entity/key and policy anchor
is indistinguishable hidden history for ordinary protected consumers.
Provisioning rejects missing, extra, or mistyped facts as `RDB-AR010`; it does
not silently drop an unknown fact or substitute a default value. A role whose
selected policy reads `principal.id` also rejects a principal that is not
canonical lowercase UUID text before capability creation.

## Contract declarations

A principal fact has a symbolic name and either a supported scalar type or a
bounded scalar set. A row policy names one entity and defines at most one rule
for each operation class:

```riff
principal fact team_ids: list<uuid, 32>

row policy DocumentAccess on Document {
  allow read when visibility == Public
    || owner_id == principal.id
    || team_id in principal.fact.team_ids
  allow create when owner_id == principal.id
  allow update when owner_id == principal.id
  allow delete when owner_id == principal.id
}
```

The closed expression language supports:

- fields of the protected row;
- `principal.id`, `principal.kind`, and declared `principal.fact.<name>`;
- typed constants and enum variants;
- equality, inequality, null/existence, bounded membership, `&&`, and `||`;
- one complete indexed, partition-local relationship-existence probe.

It does not support request-provided predicates, callbacks, arbitrary
functions, dynamic field names, recursion, nested relationship traversal,
unindexed scans, cross-partition probes, clocks, randomness, filesystem or
network access, or a client-side evaluator. Unsupported forms fail during
contract compilation with a source span.

## Exact limits

| Dimension | V1 maximum |
|---|---:|
| Principal fact schemas per contract/capability | 32 |
| Scalar members per set-valued fact | 64 |
| Complete canonical capability facts | 64 KiB |
| Named row policies | 1,024 |
| Rules per policy | 4 |
| Expression nodes per rule | 128 |
| Disjunctive leaves per rule | 16 |
| Indexed relationship probes per rule | 1 |
| Complete index arguments per probe | 16 |
| Complete policy catalog | 1 MiB |

Each relationship probe must name a declared index completely. Its target
partition prefix and the source row route must have the same symbolic field and
type. There is no fallback scan.

## Roles and exact identity

Application Source V6 and V7 make `row_policies` a required array on each role. A
role compiling a protected read or mutation must select a policy containing
the corresponding `read`, `create`, or `update` rule. Unknown policies,
multiple policies for the same protected entity, and missing operation coverage
fail closed.

The compiler emits Application Manifest V4 and V5, Application Lock V7 and V8, and role
definition format V3. The lock safely names the selected policy, entity, and
operation classes. The contract bundle hash covers the complete executable
policy IR, and the role hash covers its policy selection and required public
fact schemas. Existing V1–V6 fixtures remain byte-exact; the current rotation
receipt is `fixtures/application-locks/row-policy-rotation-v1.json`.

Catalogs may expose a visible policy name, entity name, operation classes, fact
name, and symbolic fact type. They do not expose policy bytecode, stable numeric
IDs, hidden branches, row values, or a capability's fact values.

## Principal facts and delegation

Facts are authorization state, never request claims. The V1 fact set:

- sorts fact names and set members canonically;
- rejects duplicate names and members;
- supports only checked scalars or one bounded scalar set;
- has a strict versioned decoder that rejects non-canonical bytes; and
- redacts values from `Debug` output.

An authorization binding ties the set to one capability ID and nonzero
revision, database, environment, principal ID/kind, canonical audience set,
tenant scope, issue time, and exclusive expiry. Delegation inherits database
and environment. A row-policy-bound delegator can reduce audiences and scope,
shorten a lifetime, and reduce permitted policy operations. The delegated
capability keeps the same principal ID, actor kind, and exact canonical facts.
Removing a fact or set member can widen a rule that uses negated membership.
Subset delegation also preserves vector-inspection target and count bounds.
An operator with capability administration authority can issue an independent
grant for a different principal.

Capability Record V4 is an additive successor: V1, migration-only V2, and
installation-only V3 remain byte-exact. V4 is selected only for a checked
row-policy extension, and its decoder rejects missing extensions, noncanonical
fact or binding order, duplicate entity selection, unknown operation tags, and
role-identity substitution. Current authorization reconstructs facts only from
the transaction-current retained record. Authoritative RiffQL, native projected
queries, compiled commands, live named RiffQL watches, compiler-anchored event
replay/streams, protected consumer state, and contextual subscriptions/reactions
are enabled protected surfaces. The generic database-wide reactive wakeup, commit stream (`SubscribeCommits`),
pending outbox listing (`ListPendingOutboxDeliveries`), server statistics
(`Stats`), and unfiltered kernel read operations (`GetEntity`, `ScanIndex`,
`QueryProjection`, `GetCommit`, `ScanCommits`, `TraceProvenance`) are refused
to any capability carrying a row-policy grant on gRPC and MCP alike; operator
callers without a row-policy grant continue to access them under their ordinary
permissions.

## Binding a protected role

Principal facts are supplied only by an operator while binding the exact
compiled application role. They never appear in a generated query or command
method and cannot be overridden by an application request. Write one bounded
JSON object whose keys exactly match `riffdb role describe`'s
`principal_fact_schemas`, then bind it explicitly:

```json
{
  "team_ids": [
    { "$uuid": "00000000-0000-0000-0000-000000000008" }
  ]
}
```

```bash
riffdb role bind riffdb.application.json \
  --role DocumentReader \
  --principal 00000000-0000-0000-0000-000000000007 \
  --actor-kind service \
  --audience document-service \
  --principal-facts principal-facts.json \
  --credential-output .riffdb/document-reader.credential
```

The facts document uses the same natural symbolic JSON values as application
inputs. Missing, extra, wrongly typed, duplicate, or over-bound facts fail
before capability creation with `application_role_principal_facts_invalid`.
Enum facts use variant names; the compiler resolves them against that fact's
declared enum, for example `{ "$enum": "Internal" }`, so operator files never
contain stable numeric enum IDs. Lists of enum facts use the same tagged form
for each member.
When a selected policy reads `principal.id`, the bound principal must be a
canonical lowercase UUID. Diagnostics may name the required fact and public
type but never render its value.

`riffdb application deploy --provision-role`, `riffdb push --provision-role`
and `riffdb application bind-dev-role` take no facts document. They refuse a
role that declares principal facts with
`application_role_principal_facts_required`, and a role whose policy cannot
bind `app:<application>` with `application_role_principal_unbindable`. Both
refusals happen before any remote change and mint no capability; bind such a
role with `role bind` as shown above. See
[application manifests](../getting-started/APPLICATION-MANIFEST.md).
