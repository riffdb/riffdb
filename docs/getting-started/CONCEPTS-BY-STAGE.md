# Learn RiffDB in six stages

RiffDB has a large vocabulary because it compiles schema, writes, queries,
authorization, search, and migrations up front. You do **not** need all of it
on day one.

Use this page as a map: adopt only the three concepts for the goal you are
solving right now, and leave everything else for when your application actually
needs it.

## The six stages

| Developer goal | Concepts to learn now | Ignore for now |
|---|---|---|
| **1. Store your first record** | Entity, command, query | Locks, bundles, frontiers, projections, reactive modules |
| **2. Build your first feature** | Aggregate, partition, outcome | Conflict-key tuning, row policies, migrations |
| **3. Handle concurrent changes** | Idempotency key, revision, conflict key | Sagas, follower reads, replication |
| **4. Add search** | Index, projection, freshness | Provider descriptors, generations, watermarks |
| **5. Support multiple customers** | Role, capability, row policy | Principal-fact delegation, offline key rotation |
| **6. Ship a change** | Contract version, lock, migration | Serving floors, forward shims, retirement fences |

## Everyday commands

For ordinary local development, you only need three commands:

```bash
riffdb check        # compile sources, refresh lock and typed SDK bindings
riffdb dev          # start a local database and watch or run your app
riffdb push         # deploy reviewed changes to a running database
```

When a local `riffdb dev` session is running in another terminal, inspect it
with:

```bash
riffdb dev status   # concise session, contract, module, and surface summary
riffdb dev inspect  # detailed entities, commands, queries, indexes, and quick commands
```

The lower-level `riffdb application ...`, `riffdb contract ...`,
`riffdb query ...`, and `riffdb migration ...` subcommands remain available for
CI pipelines (`riffdb check --locked`), deployment automation, and operator
workflows.

## Stage 1: Store your first record

Start with three building blocks in `riffdb/contract.riff` and
`riffdb/queries/`:

- **Entity**: a typed record with a primary key (`key (...)`) and fields.
- **Command**: the only way application code writes state. Every write is
  compiled and atomic.
- **Query**: a named, bounded RiffQL read compiled into a typed client method.

Start here: [Your First Application](FIRST-APPLICATION.md).

## Stage 2: Build your first feature

When one command needs to touch multiple records safely, add:

- **Aggregate**: declares which entity (or root + child entities) a route owns.
- **Partition (`partition_by`)**: the locality boundary for atomic commands and
  leading index keys (for example `workspace_id` or `store_id`).
- **Outcome**: the typed union returned by a command (`Created`, `AlreadyExists`,
  `StaleRevision`) so business branches are explicit return values rather than
  untyped exceptions.

Deep dive: [How to Design Your First RiffDB Data Model](DATA-MODEL-DESIGN.md).

## Stage 3: Handle concurrent changes

When two requests race on the same resource or a client retries over an
uncertain network, rely on:

- **Idempotency key**: guarantees a retried command commits at most once and
  replays its exact stored outcome.
- **Revision (`checked_by` / workflow revision)**: detects stale updates and
  returns a typed conflict outcome instead of silently overwriting a concurrent
  write.
- **Conflict key (`conflict_key`)**: controls which concurrent writes serialize
  against each other inside a partition.

Deep dive: [Command and Invariant Cookbook](../contracts/COMMAND-INVARIANT-COOKBOOK.md).

## Stage 4: Add search

When you add sorting, filtering, full-text, or vector similarity:

- **Index**: explicit `index`, `text_index`, or `vector_field` declarations
  that keep every query bounded with no table scans.
- **Projection**: derived, rebuildable read views maintained asynchronously
  from the authoritative commit log.
- **Freshness (`read_after_commit` / `causalSession`)**: tells a query the
  minimum commit sequence it must observe before returning results.

Deep dives: [Build a Sortable, Filterable, Paginated Table](../riffql/DYNAMIC-TABLES.md)
and [Vector Search](VECTOR-SEARCH.md).

## Stage 5: Support multiple customers

When multiple workspaces, roles, or AI agents share one database:

- **Role**: a compiled least-privilege allowlist of commands, queries, and
  reactive operations declared in `riffdb.application.json`.
- **Capability**: a signed bearer credential bound to one role (and optional
  principal facts).
- **Row policy**: compiled predicates enforced automatically on every query,
  count, search, watch, and MCP tool call.

Deep dive: [Compiled Row Policies](../security/ROW-POLICIES.md).

## Stage 6: Ship a change

When evolving a populated database without downtime:

- **Contract version**: monotonically increasing integer (`version 2`) identifying
  each immutable schema release.
- **Lock (`riffdb.application.lock.json`)**: pins exact source, contract,
  query-module, and generated-client hashes for reproducible CI and deployments.
- **Migration (`.riffm`)**: explicit backfill, rename, or acknowledgement proof
  required only when a change is not purely additive.

Deep dive: [Evolving a Populated Application End to End](../contracts/EVOLUTION-WALKTHROUGH.md).
