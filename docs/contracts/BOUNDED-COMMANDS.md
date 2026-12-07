# Bounded Delete Commands

> Surface status: grammar, executable IR v16, atomic runtime execution, and generated Rust, Go,
> TypeScript, Python, and MCP bindings are implemented. Collection commands use the ordinary
> symbolic command service; they do not introduce a generic transaction API. Compiler-bounded
> one-hop cascade grammar, executable IR V13, and the command/runtime/storage path are implemented.
> Generated Rust, Go, TypeScript, and Python cascade facades expose the declared typed success and
> overflow outcomes; generated MCP deliberately omits secret-bearing query output.

## Atomic unary delete and preimage return

An ordinary idempotent `command` may delete exactly one complete-primary-key,
partition-local entity whose structural policy is `no_inbound`. The delete binding denotes the
immutable transaction-current preimage: requirements, explicit events, and the declared outcome
all read the same record and version carried as the delete mutation's prior image.

```riff
command ConsumeToken {
    input request_id: uuid
    input organization_id: uuid
    input token_id: uuid
    idempotency_key request_id

    delete OneTimeToken(organization_id, token_id)
        as token
        else TokenMissing {}

    return TokenConsumed {
        identifier: token.identifier,
        value: token.value reveals token.value
    }
}
```

Absence selects `TokenMissing` with no mutation. If another command updates or deletes the row
after evaluation, transaction-current validation discards the entire evaluated graph and performs
bounded whole-command reevaluation. Therefore an update winner supplies the new preimage, while a
delete winner supplies the missing outcome; a stale preimage is never persisted or released.
Idempotent replay returns the already-persisted consumed or missing outcome without another read or
delete attempt.

All returned, required, and event-bound preimage fields are compiler-declared access dependencies.
Complete-record use remains explicit and schema-bounded; forward-compatible unknown stored fields
remain in the mutation's prior-image evidence but do not become public output. Secret fields require
an explicit `reveals` declaration and independent release-time field authority—delete permission
does not grant reveal permission. Sets, a second alias for the target, multiple ordinary deletes,
`restrict`, `cascade`, and caller-selected targets receive source diagnostics. Those broader
deletion policies remain available only through the compiler-bounded collection forms below. A
`bulk command` deletes only inside its `for` loop: a `delete` beside the loop is refused as
`RDB-C045` at that delete, so a row of another aggregate is deleted either by the loop or by a
separate ordinary command.

Generated Rust, Go, TypeScript, and Python clients expose the same closed consumed/missing outcome
union and publish exact symbolic metadata for every secret outcome field. Generated MCP command
schemas carry that same value-free metadata. TypeScript also generates a structured-redaction
helper, while Rust, Go, and Python redact the default diagnostic representation. MCP never gains a
raw delete or transaction method.
CLI and transport uncertainty recovery retain the original idempotency identity, so a response lost
after commit resolves to the persisted outcome rather than executing another delete.

The value-free external acceptance receipt at
`fixtures/unary-delete-preimage/external-consumer-receipt-v1.json` binds the generic consume plans
and generated artifacts to a Rust, Go, TypeScript, and Python loopback over one real TLS service.
The harness creates consumer workspaces outside the repository; no framework schema, adapter,
route, generated profile, or authentication policy is retained by RiffDB.

A delete inside a selected `decide` arm applies the same compiled
referential-delete policy. A restriction returns the declared refusal
outcome, and a cascade deletes the children before their parent. Only the
selected arm can apply its deletes.

## Compiler-bounded collection commands

RiffDB collection writes are compiled commands, not caller-defined transactions. A `bulk command`
may expand exactly one bounded list, once, with no nesting or data-dependent iteration. The
compiler proves the complete partition, aggregate, conflict, read, write, index, and capacity
sets before deployment. The baseline tier admits at most 256 list elements and 256 statically
possible authoritative mutation instances. The high-cardinality tier admits at most 1,024 list
elements and 4,096 statically possible authoritative mutation instances. In both tiers, the
complete canonical input-and-write graph is bounded at 8 MiB and the declared write graph at 4 MiB.

Mutation-instance accounting is conservative and closed: every non-read binding outside the loop
is charged once, every non-read binding inside the loop is charged once per declared maximum
element, and checked cascade fan-out is charged at its declared maximum. A command crosses into the
high-cardinality tier if either baseline ceiling is exceeded. The compiler then selects contract,
executable-IR, and bundle V23 automatically; callers cannot opt in, select a larger limit, or split
one invocation inside RiffDB. Commands within both baseline ceilings keep their least-sufficient
pre-V23 identity. Checked cascade deletion retains its independent 256-instance ceiling.

High cardinality changes only the statically admitted envelope. It does not relax the one-list,
one-partition, conflict, index-maintenance, aggregate-byte, graph-byte, request-byte, durability,
idempotency, or atomic-commit guarantees. A legal invocation therefore commits its complete
authoritative mutation set and outcome once, or commits none of it; there is no partial-success or
application-visible batching surface. The 256-key conflict ceiling counts distinct derivations
after canonical deduplication: bindings that derive one conflict key from structurally equal
expressions are charged once. Against that ceiling, a distinct derivation whose expressions read the
element is charged once per declared maximum element, unless it is exactly the proved partition
route, which all elements share and which is charged once; every other distinct derivation is
charged once. The declared-key count is separate: a derivation whose binding is inside the loop, or
whose expressions read the element, is evaluated once per element, so a binding outside the loop
whose unique key is written from the element declares one key per element. Before deduplication a
command declares at most 4,096 keys: one per element for each such derivation and one for every
other derivation. Either refusal is
`RDB-C020` `command_conflict_keys`; see "Command conflict-key bounds" in the
[contract language overview](./).

```riff
entity Row {
    key (organization_id: uuid, row_id: uuid)
    delete_policy no_inbound
}

aggregate Rows {
    root Row
    partition_by organization_id
    conflict_key (organization_id, row_id)
}

bulk command DeleteRows {
    input request_id: uuid
    input organization_id: uuid
    input row_ids: list<uuid, 1..64>
    idempotency_key request_id

    for row_id in row_ids {
        delete Row(organization_id, row_id) as row else Missing {}
    }

    return Deleted {}
}
```

Every accepted delete names a policy on the entity:

- `delete_policy no_inbound` is legal only when no declared relationship targets the entity.
- `delete_policy restrict Child.by_parent` requires every inbound relationship to be covered by
  that exact, canonical, partition-local reverse-index prefix. The command plan records a
  transaction-current empty-prefix check; a runtime scan or unindexed relationship discovery is
  never substituted.

An inbound relationship can belong to another aggregate when the compiler
proves the same partition route. Restriction reads the reverse index in the
referencing aggregate's namespace and validates its generation at commit.

An indexed-restrict delete must name the business result separately from a missing row:

```riff
delete Parent(tenant_id, parent_id) as parent
    else Missing {}
    restrict Referenced {}
```

If the reverse index is nonempty, RiffDB persists `Referenced` as the command's typed zero-mutation
outcome. If a reference races with the delete, transaction-current validation reevaluates the
whole bounded command and selects `Referenced`; it does not spin on an infrastructure retry.
Grammar/IR v6 permits one indexed-restrict delete template per command.

Set-null, orphaning, cross-partition deletion, physical history removal, nested loops, and
caller-supplied callbacks are not part of this surface. A bounded delete may target an entity
with declared unique keys. RiffDB derives and removes each exact old index entry from the checked
predecessor inside the authoritative write transaction; application input does not supply or
guess a release conflict for a value visible only in that predecessor. Ordered execution is
intentional: a create submitted before the delete still receives the typed unique conflict, while
a create admitted after the committed delete may reuse the released value. Commands in the same
writer group validate unique occupancy and inbound deletes against preceding transaction-local
mutations. `RDB-C044`, the former
feature seal for this audited path, is retired; unsafe deletion policy remains the source-spanned
`RDB-C045` refusal. Ordinary commands support only the single exact-key `no_inbound` form described
above; indexed restrict and cascade deletion remain compiler-bounded collection commands.

## Compiler-bounded one-hop cascade (V13)

An exhaustive `cascade` policy may name direct inbound relationships whose source rows share the
target aggregate, partition derivation, and aggregate conflict key. Every source entity must have
`delete_policy no_inbound`; recursive and multi-level deletion remain unavailable.

```riff
entity User {
    key (organization_id: uuid, user_id: uuid)
    delete_policy cascade {
        relationship Account.account_user using Account.by_user maximum 32
        relationship Session.session_user using Session.by_user maximum 32
    }
}

bulk command DeleteUsers {
    input request_id: uuid
    input organization_id: uuid
    input user_ids: list<uuid, 1..3>
    idempotency_key request_id

    for user_id in user_ids {
        delete User(organization_id, user_id) as user
            else UserMissing {}
            cascade CascadeLimitExceeded {}
    }

    return UserDeleted {}
}
```

The compiler requires every direct inbound relationship exactly once, an exact canonical reverse
index prefix, a positive maximum, at most 32 entries, and at most one cascade delete template per
command. It proves `root maximum * (1 + sum(relationship maxima)) <= 256` and charges the complete
possible predecessor graph against the 4 MiB command write graph. Callers provide only root keys and ordinary inputs;
they cannot choose relationships, indexes, maxima, child keys, or traversal depth.

Cascade contracts emit the least-sufficient bundle, grammar, and executable IR identity V13.
Contracts without cascade continue to emit V1 through V12 as appropriate. This compiler package
is deployable by a V13-capable runtime. After acquiring the command's canonical aggregate conflict,
the coordinator reads each named reverse-index prefix only through its compiler-declared
`maximum + 1` bound. If any prefix returns the extra row, it durably records the declared cascade
outcome with no entity mutation. The root and every present candidate in that bounded
maximum-plus-one set are nevertheless materialized and checked against the transaction-current
capability revision and row policy before the outcome is released. An unauthorized caller therefore
cannot distinguish an absent, within-limit, or over-limit protected relationship by observing the
cascade result. Otherwise the runtime rereads the roots, discovered predecessors, and range epochs
in one consistent view and evaluates one children-before-parent graph.

The persisted entity mutations remain canonically ordered in the existing command envelope. This
is a physical encoding detail: the validated semantic graph proves every child precedes its parent
before the commit coordinator derives the ordinary tombstones, index removals, provenance,
changelog, and commit records. Crash recovery, idempotent replay, backup/restore, and follower
application therefore use the same paths as any other bounded collection delete.

Duplicate collection keys or distinct mutable bindings resolving to the same entity target reject
the whole command with a typed validation error without stopping the commit coordinator. Commands
whose materialized read state or scan page exceeds the fixed storage size limits fail with
`ExecutionFailureCode::ResourceLimit` rather than stopping the coordinator. A cascade delete
counts each cascade relationship at its declared maximum plus one children against the command's
read-target, read-dependency, entity-mutation, index-delta, index-work and index validation-position
limits, and against its affected index-epoch targets and their state bytes, whether or not the
parent has children, so a delete with many other reads or writes can answer `ResourceLimit`
with no children at all. At compilation, any command whose declared maximum write graph can exceed 4 MiB—counting entity
post-images twice, durable events once plus their 44-byte outbox references, each record at
`min(declared_max, 1 MiB)` (or its declared `aggregate_bytes`), and cascade deletes at their
declared maximum—is refused with `RDB-C020` (`command_write_graph_bytes`). At execution, a command whose own
write set exceeds the 4 MiB per-command write cap fails with the non-retryable `ResourceLimit` error
and writes nothing, since no retry can fit. The cap applies separately to the command's semantic
write set and to a conservative encoded bound computed before any sequence is assigned, in which
each entity post-image, index entry and index epoch counts twice (the physical row and the
command's capsule copy) and each prior image a mutation replaces or deletes counts too, so a write
set can be refused at about 2 MiB of actual entity data. Before its sequence, each command is also
admitted to its durability epoch's journal frame against a bound computed from its encoded write
set, its journal mutations, its capsule framing and its service audits. A command whose bound
cannot fit an empty frame answers `ResourceLimit` the same way. That can happen under 4 MiB at very
high mutation counts, or on the Compact storage profile, whose frame is 4 MiB. A command that fits
alone but not beside the epoch's other commands waits for a fresh epoch; callers see no error. A cascade child the caller's
row policy hides is not counted there, nor in the evaluated-command or staged-write sizes; instead
every cascade relationship counts its declared maximum plus one deletes, each at the child entity's
largest key, index entries and vector evidence, against the write-set and staged-write sizes and
the vector-evidence target limit, whether or not the parent has children (maintained vector
observation and health rows are put and charged once per distinct row at their bounded type
maxima—model identity and version strings are bounded at 128 bytes at compilation, and activation
refuses a 33rd model revision per field or a 257th `(entity, vector_field)` pair across the
lineage). Group or storage capacity
pressure from other commands still answers the retryable `StorageUnavailable`. All expanded
effects, the typed outcome, events, provenance, idempotency record, and commit record are one atomic
command result. A crash or retry can expose only the complete persisted result or complete absence;
an element-level partial result is not part of the protocol.

External adapters can exercise this surface through generated Rust, Go, TypeScript, and Python
clients while retaining their own identity, session, and application models. RiffDB supplies only
the generic compiled data command, authorization, and durability guarantees.

## Correlated aggregate element bytes (V16)

When a list's individual element maximum multiplied by its cardinality would reject a useful
atomic command, the expanded input may declare one smaller aggregate bound:

```riff
bulk command WritePolicyMutations {
    input request_id: uuid
    input mutations: list<PolicyMutation, 1..100>
        aggregate_bytes <= 900000
    idempotency_key request_id

    for mutation in mutations {
        create PolicyMutation(mutation.organization_id, mutation.mutation_id) as stored
            else Exists {}
        set stored.context = mutation.context
    }

    return Written {}
}
```

The number is compiler-owned, positive, and applies only to the single list expanded by the bulk
command. It is the sum of the complete canonical binary documents for the submitted elements;
it is not JSON, Protobuf, compressed, or in-memory size. Every element still obeys its individual
type and byte bounds, and the list still obeys its count bound.

The compiler derives how many times element-variable bytes can appear in the canonical command
input, entity mutations, and events. It proves the command's least-sufficient root request
envelope, `fixed bytes + aggregate bytes * derived copy coefficient <= 8 MiB` for the complete
input-and-write graph, and the 4 MiB declared write-graph ceiling. Unsupported flows,
arithmetic overflow, or an excessive result fails at the source clause. The coefficient is
stored in executable IR V16 and cannot be selected by an application or caller.

Generated Rust, Go, TypeScript, and Python methods compute the exact canonical sum before opening
the transport. MCP publishes `x-riffdb-aggregateCanonicalElementBytes` on the list schema. The
service recomputes the sum authoritatively before effects, and the deterministic runtime retains
the complete graph check. No layer splits, truncates, retries a subset, or returns partial element
outcomes.

## Client and CLI preflight

Generated Rust, Go, TypeScript, and Python methods carry the compiler's exact inclusive list
minimum and maximum. They reject an out-of-range collection before invoking the transport. The
generated MCP JSON Schema carries the same `minItems`, `maxItems`, and any compiled aggregate
canonical-element-byte extension. Canonical command encoding
also enforces the fixed document-byte ceiling before a request is sent; no client silently splits
one atomic collection command into smaller writes.

## Large atomic command inputs

Most commands retain the original 1 MiB complete input ceiling. When the compiler proves that a
command's typed maximum is greater than 1 MiB but no greater than 4 MiB, that command selects the
additive V22 contract identity and carries its exact maximum in the executable plan. There is no
source flag or caller option for this behavior.

Only the complete root command-input record receives this headroom. Every string, bytes value,
list, nested record, entity, event, and outcome retains the ordinary 1 MiB canonical document
ceiling, the complete input-and-write graph is bounded at 8 MiB, and the declared write graph is
bounded at 4 MiB. The
service materializes the exact canonical input and enforces the plan maximum before evaluation or
effects. Small command inputs keep byte-identical canonical encoding and idempotency hashes.

Command-bearing gRPC, application-session, contextual-reaction, MCP, CLI, command-batch, and local
driver messages have a fixed 8 MiB frame ceiling to hold bounded Protobuf, JSON, field-name, and
base64 overhead. The frame is not decoded command capacity: ordinary services still accept 1 MiB,
and large commands still stop at both 4 MiB and their lower compiler-proved plan maximum.

For example, one MLflow-shaped command may create a Run, up to 100 indexed tag children whose
values are individually bounded to 8,000 bytes, and one packed hydration field atomically. RiffDB
does not split the command, reduce the legal tag count, omit search rows, or make the adapter
coordinate multiple writes.

## High-cardinality atomic collections

Collection commands retain their original 256-element and 256-possible-mutation tier unless the
compiler proves that the source needs the additive V23 identity. V23 permits one declared list of
at most 1,024 elements and at most 4,096 possible authoritative mutations. The mutation proof
counts each fixed non-read binding once and each collection-local non-read binding once per
declared element, using checked arithmetic. The independent 256-row cascade ceiling is unchanged.

This is count capacity, not a larger transaction escape hatch. The compiler still proves one
partition and one mutation aggregate, and the existing conflict, observation, dependency, index,
event, 4 MiB input, 4 MiB write-graph, 8 MiB input-and-write graph, 8 MiB frame, cancellation, and deadline bounds all apply
independently. A command may therefore fit the 1,024-element tier and still be rejected by another
closed resource. V1 through V22 retain their exact 256/256 interpretation and bytes.

Generated Rust, Go, TypeScript, and Python bindings expose the source-declared maximum rather than
the process ceiling. CLI, MCP, local-driver, and remote gRPC submissions use that same sealed plan;
none can choose V23, split the collection, retry a subset, or stage a partial result. The checked
adapter corpus executes one 1,000-metric operation plus its fixed summary mutation through a
generated binding and redb, replays the same outcome, and proves a forced business failure leaves
neither a visible row prefix nor an extra summary revision.

The CLI accepts inline JSON, `@file`, a file path, or `-` for stdin. Nested collection elements are
ordinary symbolic JSON records; scalar tags remain explicit where JSON has no lossless native
form:

```json
{
  "request_id": {"$uuid":"018f0f8b-7c6d-7e31-8a4f-000000000001"},
  "tuples": [{
    "store_id": {"$uuid":"018f0f8b-7c6d-7e31-8a4f-000000000002"},
    "tuple_id": {"$uuid":"018f0f8b-7c6d-7e31-8a4f-000000000003"},
    "object": "document:roadmap",
    "relation": "viewer",
    "subject": "user:agent"
  }]
}
```

Pass the exact application source to make the CLI load its checked lock and reject the compiled
collection count before connecting:

```bash
riffdb command run WriteTuples \
  --application riffdb.application.json \
  --input @write-tuples.json
```

Without `--application`, local byte and structural bounds still apply and the server remains the
authoritative fail-closed validator, but the ad-hoc CLI cannot know a command-specific list range.
