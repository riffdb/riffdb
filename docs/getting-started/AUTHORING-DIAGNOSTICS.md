# Authoring diagnostics

Every local application compiler path returns the same bounded
`riffdb-authoring-diagnostic/v1` semantics. Human CLI output and `--output json`
are renderings of one checked value; builder MCP uses the JSON form unchanged.

Each diagnostic contains:

- a stable stage and code;
- a workspace-relative source path and half-open UTF-8 byte span when the
  originating compiler has one;
- a bounded symbolic path, never a submitted runtime value;
- one closed cause and closed corrective-action codes;
- what happened to local files; and
- whether to correct source, review and write a lock, retry the same inputs, or
  contact an operator.

Example:

```text
RDB-QP003 [query_plan] query has no bounded index access plan
  --> riffdb/queries/list_items.riffq:6:5
  symbol: ListItems.Item
  cause: missing_index
  fixes: add_index
  files: no_files_changed; retry: correct_source
```

Human output gives the path, then the 1-based line and column of the span's
start, indexed from the exact text the compiler read; it falls back to the
half-open byte range (`:104..179`) only when no source text is available. JSON
output always carries the byte `span`, and `--output json-v2` adds the start and
end `location`. `riffdb contract explain` locates its diagnostics the same way:
a path under the current directory is shown relative to it, any other path by
its file name, and standard input as `<contract>`.

The location points into the caller-owned local file. RiffDB does not copy
source snippets, literals, command inputs, credentials, application values,
hidden schema, engine errors, or arbitrary library prose into the diagnostic,
logs, evidence, or MCP output.

The main correction codes are deliberately executable concepts:

- `use_language_reference`: correct syntax using the bundled grammar. When an
  `invariant` expression uses an unsupported function call such as
  `length(title) > 0`, `RDB-S004` spans `length(title)`, explains that contract
  invariant expressions do not support `length(...)` (only `coalesce(...)` is a
  supported expression call), and suggests the direct comparison (`title != ""`)
  when testing a declared `string` field for emptiness.
- `correct_symbol` / `correct_type`: resolve the named contract operation or
  make exact types agree.
- `supply_partition_route`: add the complete same-partition route.
- `prove_relationship_target`: read the complete relationship target before
  the mutable binding, declare its missing-target outcome, and reuse the same
  target-key input expressions when storing the relationship fields.
- `add_index`: add the bounded index identified by query explain.
- `add_bound`: declare explicit positive cardinality/work bounds.
- `reduce_input`: reduce a complete worst-case input or query-work bound. For
  `RDB-AR007`, the diagnostic names the exact offending query, the exceeded
  budget dimension (such as `aggregate index-scan rows` or `per-step row bound`),
  its actual cost, and the applicable role ceiling (`65,535` rows for ordinary
  index scans); reduce `take`, `Limit<MAX>`, or `Set<..., MAX>` bounds or split
  independent bindings into separate queries so the dimension stays within the
  role ceiling.
- `narrow_role`: remove or correct unsafe symbolic authority.
- `write_lock`: review the symbolic/authority diff, then run
  `riffdb application lock --write`.
- `generate_locked`: restore compiler-owned output with
  `riffdb application generate --locked`.

`RDB-C017` reports `supply_partition_route` and covers one unsafe shape:
bindings whose route expressions are not provably identical. A
command MAY create and mutate records owned by different aggregates, provided
every binding derives the same partition route; the command's conflict
ownership is then the union of the conflict keys those bindings derive, so each
aggregate keeps its own key. Start from the command's complete mutation set and
make every binding derive one route. A write that genuinely spans partitions
must still be split into independently idempotent commands, because RiffDB does
not turn it into an implicit distributed transaction.

`RDB-C024` rejects a relationship change whose exact target proof is missing or
has expression drift. The complete target read must appear before the relevant
`create` or `mutate`, must declare what happens when the target is absent, and
must use the same key input expressions as the stored relationship fields. For
example, after `read Author(site_id, author_id) as author`, store
`post.author_id = author_id`. In the contract grammar, storing
`post.author_id = author.author_id` is value-equivalent after the read but is
not the same structural expression and therefore does not satisfy the proof.
The database does not infer that equivalence or weaken the declared
relationship.

`application check` always reports `no_files_changed`. A staged write failure
reports whether staging was discarded, the previous generation remains
accepted, or generated files may be partial while the exact lock was not
published. No diagnostic turns partial output into an accepted application.

During iterative source editing, `application check --source-only` compiles the
complete author-owned contract, queries, and roles without comparing the old
compiler-owned generation. Success explicitly says no lock or generated
artifact was checked. This mode never writes, deploys, or grants authority.
When a declared migration targets the current contract, the check and offline
generation use its retained `parent_bundle` to preserve stable field and
command identities across renames.

When the default lock exists, exact `application check` verifies the source, pinned
contract bundle, exact lock, and every generated artifact. It cannot report a
source-only success over a stale lock. With no lock present, success explicitly
says that only symbolic sources compiled and that no lock or generated artifact
was checked.

Source, lock, or generated-artifact drift is always the structured
`RDB-AL008` diagnostic with `identity_drift` and `write_lock`. This includes an
interrupted or substituted generated file; the CLI, JSON output, and builder
MCP never replace it with unstructured process text. Review the symbolic diff
before writing a new lock. If source was not intentionally changed, restore it
and regenerate from the existing exact lock instead.

`RDB-AR003` describes a disagreement between a role's exact manifest contract
and the contract bundle used to derive its grant; it is not a report about an
older capability still stored by the server. With lock V3, role operations use
the pinned parent-aware bundle, so an exact `application check` and an
`RDB-AR003` from the same unchanged workspace would be an implementation defect,
not a reason to rewrite the same lock repeatedly. A deliberately widened role
instead produces a new role definition hash and requires
`--replace-role-credential`; replacement diagnostics include the retained and
locked role hashes in JSON when both are known.

`RDB-AR011` reports a compiled command or named query that is not granted to any
role in a non-empty `riffdb.application.json` manifest, together with a fix hint
showing how to add the operation to `roles[].commands` or `roles[].queries` so
generated SDK role clients and MCP roles can call it. `RDB-AR012` refuses
`--sync-manifest` without `--sync-role <ROLE>` when a manifest declares multiple
roles, and `RDB-AR013` refuses `--sync-manifest` without `--sync-role <ROLE>`
when a starter-less manifest declares zero roles (`roles: []`), advising how to
create the initial application role explicitly.

Use JSON when an agent or editor needs deterministic fields:

```bash
riffdb --output json application check
```

Malformed, unknown, oversized, or path-escaping diagnostic inputs fail closed;
they cannot introduce a new fix, retry instruction, source path, or prose field.
