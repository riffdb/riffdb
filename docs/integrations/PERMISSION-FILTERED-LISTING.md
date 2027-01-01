# Scalable Permission-Filtered Listing

Applications that pair RiffDB with an external authorization engine such as
OpenFGA frequently need to list every resource a user can view—for example,
calling OpenFGA `ListObjects` to discover authorized `todo` IDs and then
hydrating those records from RiffDB via generated `todosByIdsAll` or bounded
partition-set queries.

Naive implementations of this pattern fail in production in four predictable
ways:

- OpenFGA `ListObjects` stops at its server limit or deadline and returns an
  **unordered**, silently truncated list.
- Passing mixed-partition IDs into a single-partition query fails validation or
  forces N+1 round trips.
- Sorting and slicing only one chunk produces broken pagination across owners.
- A concurrently deleted or revoked record causes an unhandled `NotFound` or
  existence leak.

This cookbook documents how to keep permission-filtered listing bounded,
deterministic, and honest about completeness.

## Choose the right listing topology

| Access model | Recommended pattern | Ordering & pagination owner |
|---|---|---|
| Access is granted at **workspace / org / owner** granularity (bounded set of authorized partitions) | **Partition-set query** (`owner_id in $owner_ids` via [Bounded Partition-Set Queries](../riffql/PARTITION-SET-QUERIES.md)) | **RiffDB** k-way merge heap + opaque database cursor |
| Access is granted **per individual object** across many owners (OpenFGA `ListObjects` -> `todosByIdsAll`) | **Bounded `ListObjects` + partition-grouped batch hydration** | **Application** deterministic composite keyset merge over a bounded authorized set |
| Zero-TOCTOU authorization on every row | **Compiled [Row Policies](../security/ROW-POLICIES.md)** inside RiffDB | **RiffDB** storage snapshot (policy applied before page admission) |

Whenever your authorization model can resolve to a bounded set of RiffDB
partitions (such as the organizations or workspaces a user belongs to), prefer
a **bounded partition-set query** so RiffDB owns sorting, limits, and cursor
fencing directly. Use the `ListObjects` + hydration pattern below only when
fine-grained per-object grants span many partitions.

## 1. Upstream OpenFGA limits and pagination

OpenFGA's `ListObjects` RPC does **not** provide cursor pagination and is
subject to two server-side limits:

- `OPENFGA_LIST_OBJECTS_MAX_RESULTS` (default `1000` objects).
- `OPENFGA_LIST_OBJECTS_DEADLINE` (default `3s`).

`StreamedListObjects` lifts the 1,000-object single-response cap by streaming
object identifiers, but it still returns objects in **arbitrary order** and
still stops when the server deadline or caller cap is reached.

Always enforce an explicit caller-side cap (`MAX_AUTHORIZED_OBJECTS`, for
example `2000`) and record whether the stream completed cleanly or hit a bound:

```ts
export interface AuthorizedObjectIds {
  readonly ids: ReadonlyArray<{ readonly ownerId: string; readonly todoId: string }>;
  readonly complete: boolean;
  readonly truncationReason?: "authz_object_limit_reached" | "authz_deadline_exceeded";
}

const MAX_AUTHORIZED_OBJECTS = 2_000;

export async function fetchAuthorizedTodoIds(
  fga: OpenFgaClient,
  userId: string,
  signal: AbortSignal,
): Promise<AuthorizedObjectIds> {
  const seen = new Set<string>();
  const ids: Array<{ ownerId: string; todoId: string }> = [];
  let complete = true;
  let truncationReason: AuthorizedObjectIds["truncationReason"];

  try {
    for await (const response of fga.streamedListObjects(
      { user: `user:${userId}`, relation: "viewer", type: "todo" },
      { signal },
    )) {
      if (ids.length >= MAX_AUTHORIZED_OBJECTS) {
        complete = false;
        truncationReason = "authz_object_limit_reached";
        break;
      }
      const objectId = response.object; // e.g. "todo:<owner_id>/<todo_id>"
      if (seen.has(objectId)) continue;
      seen.add(objectId);

      const parsed = parseTodoObjectId(objectId);
      if (parsed !== null) {
        ids.push(parsed);
      }
    }
  } catch (err: unknown) {
    if (isDeadlineOrAbortError(err)) {
      complete = false;
      truncationReason = "authz_deadline_exceeded";
    } else {
      throw err;
    }
  }

  return { ids, complete, truncationReason };
}
```

Encode the RiffDB partition key inside the OpenFGA object identifier
(`todo:<owner_id>/<todo_id>`) so you can group objects by partition **before**
touching RiffDB without an extra lookup table.

## 2. Partition-aware grouping and bounded batch reads

RiffDB point-batch queries (`where owner_id == $owner_id && todo_id in
$todo_ids`) are partition-local and carry a compiled set bound (for example
`Set<Todo.todo_id, 100>`):

```riffql
query TodosByIds(
  $owner_id: Todo.owner_id,
  $todo_ids: Set<Todo.todo_id, 100>,
) {
  many todos from Todo
    where owner_id == $owner_id && todo_id in $todo_ids
    order by todo_id asc
    take 100

  return Found {
    todos: todos {
      owner_id
      todo_id
      title
      due_date
      updated_at
      revision
    }
  }
  outcomes Found
}
```

When a query accepts `Set<..., 100>`, generated clients also expose a chunked
`*All` helper (such as `todosByIdsAll`) that deduplicates IDs and slices any
partition's list into bounded chunks of at most 100 IDs. Group the OpenFGA
output by `ownerId`, bound concurrent partition fetches (for example `8`
in-flight partitions), and collect hydrated rows:

```ts
const MAX_PARTITIONS_PER_LIST = 64;
const PARTITION_CONCURRENCY = 8;

function groupByOwner(
  ids: ReadonlyArray<{ readonly ownerId: string; readonly todoId: string }>,
): Map<string, string[]> {
  const byOwner = new Map<string, string[]>();
  for (const { ownerId, todoId } of ids) {
    let bucket = byOwner.get(ownerId);
    if (bucket === undefined) {
      bucket = [];
      byOwner.set(ownerId, bucket);
    }
    bucket.push(todoId);
  }
  return byOwner;
}

export async function hydrateAuthorizedTodos(
  riff: TodoClient,
  authorized: AuthorizedObjectIds,
) {
  const byOwner = groupByOwner(authorized.ids);
  const owners = [...byOwner.keys()].sort();
  if (owners.length > MAX_PARTITIONS_PER_LIST) {
    // Refuse silently dropping partitions; surface truncation or fail closed.
    throw new PartitionFanoutLimitError(owners.length, MAX_PARTITIONS_PER_LIST);
  }

  const rows: TodoRow[] = [];
  for (let i = 0; i < owners.length; i += PARTITION_CONCURRENCY) {
    const slice = owners.slice(i, i + PARTITION_CONCURRENCY);
    const pages = await Promise.all(
      slice.map((ownerId) =>
        riff.todosByIdsAll({
          owner_id: ownerId,
          todo_ids: byOwner.get(ownerId)!,
        }),
      ),
    );
    for (const result of pages) {
      if (result.value.outcome === "Found") {
        rows.push(...result.value.todos);
      }
    }
  }
  return rows;
}
```

## 3. Sorting and pagination across owners

### Option A: Workspace/owner-level grants — push ordering into RiffDB

When OpenFGA grants access at the workspace or owner level (`user:<id> ->
member -> workspace:<owner_id>`), list the user's authorized workspaces first
and hand the bounded workspace set directly to a RiffDB **partition-set
query**:

```riffql
query ListWorkspaceTodos(
  $owner_ids: Set<Todo.owner_id, 256>,
  $limit: Limit<100> = 25,
  $after: Cursor?,
) {
  many todos from Todo
    where owner_id in $owner_ids
    order by updated_at desc, todo_id desc
    take $limit after $after

  return Found {
    todos: todos {
      owner_id
      todo_id
      title
      due_date
      updated_at
      revision
    }
  }
  outcomes Found
}
```

RiffDB executes one storage read view with a bounded k-way merge heap across
all selected partitions and mints one opaque `next_cursor` bound to the exact
`$owner_ids` set and observed partition epochs. Work scales with the requested
page size (`$limit`), not with the total number of todos across those
workspaces.

### Option B: Per-object grants — deterministic composite keyset pagination

When permissions are per-object (`ListObjects` -> `todosByIdsAll`), OpenFGA's
object order is arbitrary, so you must sort the hydrated rows using a **total,
deterministic key** that ends with `(owner_id, todo_id)` as a tie-breaker:

```ts
interface TodoCursor {
  readonly updatedAtIso: string;
  readonly ownerId: string;
  readonly todoId: string;
}

function compareTodoDesc(a: TodoRow, b: TodoRow): number {
  const aIso = a.updated_at.toISOString();
  const bIso = b.updated_at.toISOString();
  if (aIso !== bIso) return aIso < bIso ? 1 : -1; // updated_at DESC
  if (a.owner_id !== b.owner_id) return a.owner_id < b.owner_id ? -1 : 1;
  return a.todo_id < b.todo_id ? -1 : a.todo_id > b.todo_id ? 1 : 0;
}

export function paginateHydratedTodos(
  rows: ReadonlyArray<TodoRow>,
  limit: number,
  after?: TodoCursor,
): { readonly items: ReadonlyArray<TodoRow>; readonly nextCursor?: TodoCursor } {
  const sorted = [...rows].sort(compareTodoDesc);
  const filtered = after === undefined
    ? sorted
    : sorted.filter((row) => {
        const iso = row.updated_at.toISOString();
        if (iso !== after.updatedAtIso) return iso < after.updatedAtIso;
        if (row.owner_id !== after.ownerId) return row.owner_id > after.ownerId;
        return row.todo_id > after.todoId;
      });
  const page = filtered.slice(0, limit);
  const last = page.at(-1);
  const nextCursor = filtered.length > limit && last !== undefined
    ? {
        updatedAtIso: last.updated_at.toISOString(),
        ownerId: last.owner_id,
        todoId: last.todo_id,
      }
    : undefined;
  return { items: page, nextCursor };
}
```

Prefer keyset cursors `(updated_at, owner_id, todo_id)` over numeric `OFFSET`
so concurrent inserts or revocations between pages never duplicate or skip rows
silently.

## 4. Handling revoked or deleted records

Because OpenFGA and RiffDB commit independently, two races are normal:

- **Deleted in RiffDB, tuple not yet pruned from OpenFGA**: `TodosByIds`
  returns only existing rows and omits missing IDs without erroring. Treat
  missing IDs as absent—never return a placeholder entry or `404` for the whole
  listing, and enqueue an asynchronous tuple cleanup job if stale tuples
  accumulate.
- **Revoked in OpenFGA, read raced with `ListObjects`**: If the application
  requires strict post-revocation filtering on sensitive fields, either:
  - Run a final `BatchCheck` over just the final page (`<= limit` items, e.g.
    25 rows) before returning the HTTP response, discarding any row whose
    permission was revoked mid-request; or
  - Enforce [Compiled Row Policies](../security/ROW-POLICIES.md) inside RiffDB
    so revocation and query filtering share one authoritative snapshot.

Never backfill a short page by issuing an unbounded retry loop. If a post-page
`BatchCheck` filters out a few concurrently revoked rows, return the remaining
authorized rows alongside `nextCursor` positioned after the last scanned item
so the client can fetch the next page normally.

## 5. Avoiding silently incomplete result sets

The worst failure mode in permission-filtered listing is returning an HTTP
`200` array with no indication that OpenFGA stopped at `1,000` objects or
timed out—leaving users unable to find records they own.

Choose one of two explicit contracts and enforce it in your API schema:

1. **Fail closed (recommended for compliance, exports, and admin tables)**:
   When `authorized.complete === false` (object cap, partition fan-out cap, or
   OpenFGA deadline hit), return a typed `422 Unprocessable Entity` or `503
   Service Unavailable` instructing the caller to narrow the query (for example
   by selecting a specific workspace or owner partition).
2. **Explicit completeness metadata (for interactive UIs)**: Always return a
   structured envelope—never a bare JSON array—carrying `completeness`:

```json
{
  "items": [ ... ],
  "next_cursor": "eyJ1cGRhdGVkQXRJc28iOi4uLn0",
  "completeness": "truncated",
  "truncation_reason": "authz_object_limit_reached",
  "guidance": "Filter by workspace to view all matching items."
}
```

When `completeness === "truncated"`, display an explicit banner in the UI
prompting the user to narrow by workspace or owner rather than pretending the
result set is exhaustive.

## Related guides

- [Reliable Cross-System Authorization Writes](RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md)
- [Bounded Partition-Set Queries](../riffql/PARTITION-SET-QUERIES.md)
- [Compiled Row Policies](../security/ROW-POLICIES.md)
- [Generated Operational Queries](../getting-started/OPERATIONAL-QUERIES.md)
