# Evolving a populated application end to end

Changing a schema with live data raises eight practical questions. This
walkthrough answers each one in order on a running application.

## 1. Is my change backward compatible, and do existing clients keep working?

Before deploying, check compatibility against the running database:

```bash
riffdb diff
```

RiffDB classifies every schema change into one of three categories:

| Change | Compatibility | Existing v1 clients? | Migration `.riffm` needed? |
|---|---|---|---|
| Add an `optional<T>` field, new entity, new command, or new query | **Additive (compatible)** | Keep working seamlessly within the serving window | No |
| Add a required scalar field, new index on an existing entity, rename a field, or add a `unique` / `row_policy` | **Requires migration proof** | Keep working while v1 remains above the serving floor (unless command signatures changed incompatibly) | Yes |
| Add a required `vector_field` to an existing populated entity | **Cannot backfill in `.riffm`** | Make the vector field `optional<vector<N>>`, or add a separate search entity backfilled by commands | Optional / new entity |

Unchanged sorted queries (for example `order by priority desc, task_id asc`)
continue compiling cleanly across additive versions as long as the complete
contract lineage is preserved: `riffdb check` (and `riffdb application lock --write`)
automatically archives prior contract bundles and sources under
`generated/lineage/` (committed alongside `generated/riffdb.contract.bundle`,
never ignored under `.riffdb/`), so fresh checkouts, CI runs (`riffdb check --locked`),
and fresh `riffdb dev` sessions reproduce the exact contract and query-module
identities automatically. `riffdbd` retains the full installed lineage on the
server as well.

## 2. Step-by-step: Additive upgrade (v1 → v2, zero downtime)

Suppose v1 is deployed with live `Task` rows and you want to add
`field due_at: optional<timestamp>`:

1. Edit `riffdb/contract.riff`: bump `version 1` to `version 2` and add
   `field due_at: optional<timestamp>`.
2. Update `contract.version` (and `query_modules[].version` if you changed a
   query) in `riffdb.application.json`.
3. Compile, verify, and refresh the lock + typed SDKs:

   ```bash
   riffdb check
   ```

4. Deploy to the running database:

   ```bash
   riffdb push --generate
   ```

5. **What happens to existing v1 rows?** They are read cleanly by both v1 and
   v2 queries; `due_at` materializes as `None` / `null` until a v2 command sets
   it. No table rewrite or downtime occurs.

## 3. Step-by-step: Migration with backfill (v2 → v3)

Suppose you now add a **required** field `field archived: bool` (defaulting to
`false` for existing rows) and a new index `index by_archived (workspace_id, archived, task_id)`:

1. Keep the v2 bundle (`generated/riffdb.contract.bundle` copied to
   `migrations/v2.riffdb.contract.bundle`) and declare the migration in
   `riffdb.application.json`:

   ```json
   "migrations": [
     {
       "parent_bundle": "migrations/v2.riffdb.contract.bundle",
       "source": "migrations/v2-to-v3.riffm"
     }
   ]
   ```

2. Author `migrations/v2-to-v3.riffm`:

   ```riff
   migration Taskboard from 2 to 3 {
     transform Task {
       set archived = false
     }
   }
   ```

3. Validate the migration plan offline before touching the server:

   ```bash
   riffdb check
   riffdb migrate plan
   ```

4. Run a read-only server preflight against the running database (supplying a
   fresh **UUIDv7** `--operation-id`):

   ```bash
   riffdb migrate check --operation-id 01944c50-0000-7000-8000-000000000003
   ```

   `riffdb migrate check` is strictly read-only: it validates the parent,
   candidate, migration artifact, and plan against the live catalog without
   staging or mutating any server state. Staging, backfill, catch-up, and
   cutover begin in the next step.

5. Run online catch-up migration through cutover (keeping the database serving
   reads and writes during backfill):

   ```bash
   riffdb push --migrate --generate
   ```

   For environments with separate deployment and migration duties, pass
   `--migration-credential-file <path>` so the deployment credential never
   carries migration authority.

## 4. What happens to existing embeddings during model upgrades?

Vector fields carry explicit `(model, current_version)` provenance metadata.

- **Adding search to an existing entity:** Because embeddings must be produced
  by your embedding model rather than a deterministic literal expression, either
  declare the vector field on a dedicated search entity (for example
  `TaskEmbedding`) and backfill rows with an idempotent command, or make it
  optional until populated.
- **Upgrading an embedding model:** Bump `model` or `current_version` in
  `vector_field ...` in a new contract version. Existing rows are **not**
  deleted or silently mixed; RiffDB marks rows written under the prior model
  version as stale so your background re-embedding worker can query stale rows,
  recompute embeddings, and refresh them via an idempotent command until the
  stale count returns to zero.

## 5. What happens to outstanding idempotency keys?

Idempotency outcomes belong to the committing **capability lineage**.

- **Rotating a capability with the exact same role grant** (`riffdb capability rotate`
  or `riffdb push --provision-role ... --replace-role-credential` when the grant
  is unchanged) preserves the capability lineage: retries with prior
  idempotency keys replay their stored outcomes cleanly.
- **Deploying a new query module or changed role grant** issues a new
  capability lineage for the new grant so a narrower grant can never replay an
  outcome computed under a wider grant. Existing in-flight clients holding the
  previous credential continue to replay their own keys until retired.

## 6. How do I retire old clients and handle rollback?

- **Rollback before cutover:** While a migration is staged or catching up, run
  `riffdb migrate abort --operation-id <id>` to discard the staged candidate
  with zero impact on active traffic.
- **Roll forward after cutover:** Contract versions in RiffDB are immutable and
  monotonically increasing. Rather than rolling a database schema backward to a
  lower version number, keep the previous client version working inside the
  serving window while you deploy a compensating successor (`version N+1`), or
  restore from a pre-upgrade verified backup (`riffdb backup restore`) if you
  need a point-in-time state rollback.
- **Retire old clients cleanly:** Once all older clients have upgraded, raise
  the serving floor to fence out retired contract versions:

  ```bash
  riffdb contract retire-before 3
  ```

For complete migration syntax and online cutover gates, see
[Contract Migrations](MIGRATIONS.md).
