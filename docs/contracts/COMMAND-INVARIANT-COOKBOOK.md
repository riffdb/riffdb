# Command and invariant cookbook

These patterns preserve RiffDB's application safety rule: writes are
accepted only through compiled commands whose complete data dependencies,
conflicts, invariants, outcomes, and partition route are known before runtime.

A contract does not pick a grammar version. The compiler assigns the least
sufficient one for the constructs the contract actually uses, so a contract
built only from the patterns below keeps the V1 identity, and one that reaches
for a newer construct — partition-local cross-aggregate writes, high-cardinality
atomic collections — selects the version that admits it. The current maximum is
V26. `SPEC.md` §7 defines the base surface and its changelog records what each
later version added.

## Create an aggregate root

```riff
command CreateCollection {
  input idempotency_key: string<128>
  input collection_id: uuid
  input name: string<96>
  service created_at: transaction_time
  idempotency_key idempotency_key
  create Collection(collection_id) as collection
    else CollectionExists { collection_id: collection_id }
  set collection.name = name
  set collection.created_at = created_at
  return Created { collection: collection }
}
```

The idempotency input is caller-stable across retries. `create ... else`
declares duplicate handling as a typed business outcome. Every required
non-key field is assigned exactly once.

## Create a related child safely

```riff
command AddArtifact {
  input idempotency_key: string<128>
  input collection_id: uuid
  input artifact_id: uuid
  input title: string<128>
  service created_at: transaction_time
  idempotency_key idempotency_key
  read Collection(collection_id) as collection
    else CollectionMissing { collection_id: collection_id }
  create Artifact(collection_id, artifact_id) as artifact
    else ArtifactExists { artifact_id: artifact_id }
  set artifact.title = title
  set artifact.created_at = created_at
  return Created { artifact: artifact }
}
```

The dominating exact read proves the required relationship target exists in
the same partition. Do not replace it with an application preflight read:
check-then-write races are exactly what the compiled command prevents.

## Enforce state rules in the command

```riff
require StillOpen: collection.closed == false
  else CollectionClosed { collection_id: collection_id }
```

Place a requirement after the binding that supplies its fields. The condition
is evaluated transaction-current inside the command. The rejection is a
declared typed outcome, not an exception inferred by client code.

Entity or aggregate invariants use:

```riff
invariant NonnegativeQuantity: quantity >= 0
```

An invariant is part of compilation and mutation validation. Do not reproduce
it with a prior RiffQL read or a generated-client branch. If a candidate
mutation violates an entity or aggregate `invariant` after bounded attempt
evaluation, RiffDB rolls back the candidate without recording a terminal
idempotency failure and returns `RDB-INPUT-0101` (`category: "input"`,
`ApplicationErrorCode.INPUT_INVALID` in Python, recovery `correct_request`).

## Change a relationship

Read the complete new target key before mutating relationship fields:

```riff
read Shelf(collection_id, new_shelf_id) as shelf
  else ShelfMissing { shelf_id: new_shelf_id }
mutate Artifact(collection_id, artifact_id) as artifact
  else ArtifactMissing { artifact_id: artifact_id }
overwrite artifact.shelf_id = new_shelf_id
```

The compiler rejects a relationship-changing command without the dominating
target read. Required references use required fields; optional relationships
must use a contract-supported optional shape.

## Declare the evidence for each write

`set` and `overwrite` are checked per assignment. Reading another stored field,
incrementing revision, or taking a decision branch does not authorize an
unrelated replacement `set`.

| Evidence | What it establishes | What it does not establish |
|---|---|---|
| Initialization | The binding is created without a prior value | Freshness of caller-supplied values |
| State-derived update | The target is changed by a same-field arithmetic delta | Freshness or business relevance of that delta |
| Named business check | A named requirement dominates and reads the target binding | That the author's chosen predicate captures stale caller intent |
| Caller-version fence | The expected root revision matches and advances atomically | That every other command maintains the same revision protocol |
| Explicit overwrite | The author declares replacement without qualifying evidence | A precondition on the replaced value |

For arithmetic, the compiler recognizes only `target + delta`, `delta + target`,
and `target - delta`, using existing checked numeric types. Delta may read
inputs, constants, and keys but no stored state. `old * 0 + replacement` and
reading a different target field do not qualify.

Associate a business transition explicitly:

```riff
mutate Slot(tenant_id, slot_id) as slot else SlotMissing {}
require is_free: slot.free else SlotTaken {}
set slot.free = false checked_by is_free
set slot.held_by = holder checked_by is_free
```

Removing `is_free` makes these associations fail compilation. The compiler
checks the requirement's scope, execution order, and stored-state dependency.
The author asserts its relevance: even a weak predicate must never be read as
a proof of caller freshness. An invalid association fails even if another
proof would admit the write. Use one name after the value and before any
`reveals` annotation.

Use an expected revision for replacement edits:

```riff
mutate Parent(tenant_id, parent_id) as parent else ParentMissing {}
mutate Item(tenant_id, parent_id, item_id) as item else ItemMissing {}
require current: parent.revision == expected_revision else Stale {}
set parent.revision = parent.revision + 1
set item.value = value
```

The same fence covers replacement fields on `parent` itself. Merely incrementing
`parent.revision` does not. The comparison and increment must be unconditional;
revision and input must both be `i64` or both `u64`, and the increment is exactly
one, with either operand order. Children must belong to the same aggregate and
match every root-key argument. Overflow refuses the command. Relevant writers
must advance this revision, and callers must send the revision they observed;
the compiler does not enforce that protocol across all commands.

Inside a `bulk command` `for item in items { ... }` loop, an iteration-local
aggregate-root revision check (`require item_rev: parent.revision == item.expected_revision`)
paired with `set parent.revision = parent.revision + 1` in the same loop body
also qualifies as a `CallerVersionFence` for that iteration's root and
same-aggregate child mutations without repeating `checked_by item_rev` on each
`set`.

Partial updates under a revision fence or `checked_by` requirement can preserve
existing field values when optional command inputs are omitted (`null`) by using
`??` or `coalesce(...)`:

```riff
set item.title = title ?? item.title
set item.notes = coalesce(notes, item.notes)
```

### Preserve, replace, and clear nullable fields in one atomic command

Because `optional<T>` carries two states (`null` or a present value), `due_at ??
todo.due_at` distinguishes **preserve** (`null`) from **replace** (present),
which cannot by itself express **clear to `null`**. Avoid splitting clearing a
nullable field into a second command—that introduces a partial-update window
between the two commits.

Use a first-class three-state `patch<T>` command input (`ADR-0453`) paired with
`apply_patch(patch_input, entity.field)`. Under one `idempotency_key` and
revision fence, **preserve** (`keep`), **replace** (`set`), and **clear**
(`clear`) execute atomically with zero branching, closed MCP JSON Schema
validation, and typed `Patch<T>` helpers across Rust, TypeScript, Go, and
Python SDKs:

```riff
contract TodoWorkbench version 1 {
  entity Todo {
    key (org_id: uuid, todo_id: uuid)
    field title: string<128>
    field due_at: optional<timestamp>
    field revision: u64
  }

  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, todo_id)
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input title: string<128>
    input due_at: optional<timestamp>
    idempotency_key idempotency_key
    create Todo(org_id, todo_id) as todo
      else TodoExists { todo_id: todo_id }
    set todo.title = title
    set todo.due_at = due_at
    set todo.revision = 1
    return Created { todo_id: todo_id, revision: todo.revision }
  }

  command UpdateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    input title: optional<string<128>>
    input due_at: patch<timestamp>
    idempotency_key idempotency_key
    mutate Todo(org_id, todo_id) as todo
      else TodoMissing { todo_id: todo_id }
    require revision_matches: todo.revision == expected_revision
      else StaleRevision { current_revision: todo.revision }
    set todo.title = title ?? todo.title
    set todo.due_at = apply_patch(due_at, todo.due_at)
    set todo.revision = todo.revision + 1
    return Updated {
      todo_id: todo_id,
      revision: todo.revision,
      due_at: todo.due_at
    }
  }
}
```

| Desired update to `due_at` | Wire / MCP payload | SDK constructor | Atomic result |
|---|---|---|---|
| **Preserve** existing value | `{"op": "keep"}` | Rust `Patch::Keep`, TS `patchKeep()`, Go `PatchKeep[Instant]()`, Python `Patch.keep()` | Keeps `todo.due_at` unchanged while updating `title` and `revision` |
| **Replace** with a new timestamp | `{"op": "set", "value": ...}` | Rust `Patch::Set(ts)`, TS `patchSet(ts)`, Go `PatchSet(ts)`, Python `Patch.set(ts)` | Sets `todo.due_at = ts` |
| **Clear** to `null` | `{"op": "clear"}` | Rust `Patch::Clear`, TS `patchClear()`, Go `PatchClear[Instant]()`, Python `Patch.clear()` | Sets `todo.due_at = null` atomically with `title` and `revision + 1` |
| **Invalid** malformed payload | e.g. `{"op": "keep", "value": ...}` or `{"op": "set"}` | Rejected fail-closed before mutation with `RDB-INPUT-0101` | Zero state change |

Because `keep`, `clear`, and `set` hash to distinct canonical command inputs,
reusing an `idempotency_key` with a different patch state fails closed with
`RDB-COMMAND-0101` (`IdempotencyKeyReuse`).

For HTTP `PATCH` handlers and JSON APIs (`ADR-0455`), each SDK provides
fail-closed ergonomics over the exact same closed wire shape:

- **TypeScript:** `patchFromNullableInput(body.dueAt)` maps `undefined` to
  `patchKeep()`, `null` to `patchClear()`, and any present value to
  `patchSet(value)`:

  ```ts
  import { patchFromNullableInput } from "@riffdb/client";

  // PATCH /todos/:todoId with JSON body { title?: string, dueAt?: string | null, expectedRevision: number }
  const result = await todos.updateTodo({
    org_id: orgId,
    todo_id: todoId,
    expected_revision: BigInt(body.expectedRevision),
    title: body.title,
    due_at: patchFromNullableInput(body.dueAt),
  });
  ```
- **Go:** `Patch[T]` implements `json.Marshaler` and `json.Unmarshaler` for the
  closed `{"op":"keep"}`, `{"op":"clear"}`, and `{"op":"set","value":...}` JSON
  format (rejecting unknown fields, extra `"value"` on `keep`/`clear`, or
  missing/`null` `"value"` on `set`), while the Go zero value defaults to `keep`.
- **Python:** `Patch.from_nullable(value, missing=PATCH_MISSING)` maps absent
  keys to `Patch.keep()`, `None` to `Patch.clear()`, and present values to
  `Patch.set(value)`; `Patch.from_json(raw, decode)` decodes closed JSON patch
  objects fail-closed; and generated Python `*Input` dataclasses default
  `Patch[...]` fields to `field(default_factory=Patch.keep)` so omitted kwargs
  serialize explicitly as `{"op":"keep"}`.

A deliberate replacement without these proofs uses `overwrite`. It can coexist
with a revision increment or an independent business check. Creation uses
`set`; initialized bindings are checked for their existing-row case. An
invariant, an unassociated requirement, and a decision predicate do not count
as per-write evidence. Current decision requirements execute after arm effects,
so they cannot be associated as dominating checks. Bulk outer requirements
execute after element effects; they cannot justify those element assignments.

`riffdb contract explain` reports every assignment occurrence and its evidence,
including decision-arm locations and requirement/fence references. Multiple
proofs are preserved. `RDB-C048` identifies a `set` without evidence, `RDB-C049`
a contradictory `overwrite`, and `RDB-C050` an invalid business association.

Newly compiled assignment-bearing plans use grammar, IR, and bundle V25. Their
hashes and application locks change. Review each affected contract, then use
the normal lock-writing workflow. Existing deployed artifacts retain their
behavior; explain labels their classification as legacy dependency evidence.
They acquire the new checks only when their source is migrated and recompiled.

Mutually exclusive `decide` arms (`when ... => { ... }` and `else => { ... }`)
may also declare branch-local workflow `transition` and `lease` instructions on
`mutate`, `init_or_mutate`, or `observe_or_initialize` bindings, using the same
expected revision, allowed source state, lease holder/epoch fences, and
zero-mutation declared rejection outcomes as top-level instructions.

## Unique values

Declare uniqueness on the entity:

```riff
unique collection_name (collection_id, name)
```

The complete partition prefix must lead the unique key. Commands that create or
change the tuple receive compiler-derived transaction-current occupancy and
conflict checks. A `query` followed by a write is not a uniqueness mechanism.

## Safe retry rule

Reuse the exact command name, input, role, contract identity, and idempotency
key until RiffDB returns the stored terminal outcome. Never generate a new key
to escape an uncertain response. Generated command helpers own this behavior.

## Patterns intentionally unavailable

- raw insert, update, delete, or SQL;
- arbitrary transaction callbacks;
- network, filesystem, wall-clock, or process-global access in commands;
- client-side check-then-write integrity;
- cross-partition mutation or invariants (`ensure`) spanning distinct aggregates;
- reading derived projections inside a command (write decisions never depend on an asynchronous projection watermark);
- reading entities other than by complete key or one [atomic indexed first-row selection](ATOMIC-INDEXED-SELECTION.md) whose equality prefix fixes the partition and conflict keys;
- undeclared business exceptions;
- unbounded loops, recursion, scans, or collections; and
- manually supplied conflict keys, plans, IDs, field masks, or capability
  grants.

An unavailable pattern is not an invitation to work around the compiler. Model
the invariant, relationship, aggregate, command, or declared outcome so RiffDB
can prove it.

## Allocate an unspecified free slot

Use [atomic indexed selection](ATOMIC-INDEXED-SELECTION.md) when an equality
prefix fixes the partition and every conflict key. `mutate first` selects one
row and carries its index generation through commit validation. Keep the
availability requirement and explicit write associations: selection itself does
not authorize replacement. Empty results are durable and replay under the same
request identity; a new attempt after capacity changes needs a new identity.
